use std::ptr::NonNull;

use o3::{
    buffer::resident,
    depot,
    depot::{map::direct, queue::indexed::keyed},
};
use sark_core::{
    body::{credit, stream},
    decode::{request, state},
    duplex,
    life::{self, exchange::Id},
    manifold::{
        stream::Boundary,
        task::app::Runtime,
    },
};

use crate::{
    conn::{Error, event},
    server::{
        self, payload,
        state::exchange,
        task::{
            book,
            ingress::{
                Buffered, Build, Receiving, Routes, Variant,
                entry::{self, Entry},
                errors,
            },
            response,
        },
    },
    stream::Key,
};

type Output<T, E> = Result<Progress<T>, E>;

pub(in crate::server::task) struct Data<'a, 'd, P, F, B>
where
    P: request::Prepared<'d>,
    F: state::body::Flow<exchange::Accepted<'d>>,
{
    pub(in crate::server::task) entries: &'a mut direct::Table<Key, Entry<'d, P, F, B>>,
    pub(in crate::server::task) ready: &'a mut keyed::Fifo<Key, entry::Build>,
    pub(in crate::server::task) admission: &'a mut keyed::Fifo<Key, entry::Admission>,
    pub(in crate::server::task) credit: &'a mut credit::raw::Account,
}

#[derive(Clone, Copy)]
pub(in crate::server::task) enum Schedule {
    Idle,
    Ready,
}

impl<'a, 'd, P, F, B> Data<'a, 'd, P, F, B>
where
    P: request::Prepared<'d>,
    F: state::body::Flow<exchange::Accepted<'d>>,
{
    pub(in crate::server::task) fn from_book<D, X>(
        book: &'a mut book::Book<'d, P, F, B, D, X>,
    ) -> Self
    where
        D: duplex::Session<'d>,
    {
        Self {
            entries: &mut book.incoming,
            ready: &mut book.build_ready,
            admission: &mut book.admission_ready,
            credit: &mut book.body_credit,
        }
    }

    pub(in crate::server::task) fn try_route<R, E: credit::Evidence>(
        &mut self,
        stream: Key,
        request: request::Guarded<R::Guarded<state::Routed>>,
        evidence: E,
    ) -> Result<(), Error>
    where R: sark_core::decode::Decode<'d, Guarded<exchange::Accepted<'d>> = F>,
    {
        let state = request::Guarded::new(R::defer_guarded::<exchange::Accepted<'d>>(request.into_state()));
        let vacant = match self.entries.try_vacant(stream) {
            Ok(vacant) => vacant,
            Err(error) => {
                let release = self.credit.scope(|mut ledger| {
                    // SAFETY: the deferred route was created for this Book's
                    // admission and remains in its custody on failure.
                    unsafe { exchange::raw::Routed::new(state, &mut ledger) }.discard(evidence)
                });
                return Err(errors::reject(error, release));
            }
        };
        Routes::insert(vacant, self.admission, state);
        Ok(())
    }

    pub(in crate::server::task) fn take_route(
        &mut self,
    ) -> Option<(Key, request::Guarded<F>)> {
        let live = keyed::Fifo::first(self)?;
        // SAFETY: both loans come from the original admission root retained by the endpoint.
        let live = unsafe {
            live.map(|(data, index)| ((&mut *data.entries, &mut *data.admission), index))
        };
        let (occupied, queue) = direct::Occupied::from_live(live);
        let key = occupied.key();
        let (vacant, state, link) = entry::Admission::take(occupied);
        Routes::remove(vacant, &link, queue);
        Some((key, state))
    }

    pub(in crate::server::task) fn build(self) -> Build<'a, 'd, P, F, B> {
        Build {
            entries: self.entries,
            ready: self.ready,
            credit: self.credit,
        }
    }


}

pub(in crate::server::task) fn discard<'a, 'd, P, F, B, R, E>(
    mut occupied: super::Occupied<'a, 'd, P, F, B>,
    ready: &mut keyed::Fifo<Key, entry::Build>,
    admission: &mut keyed::Fifo<Key, entry::Admission>,
    credit: &mut credit::raw::Account,
    evidence: E,
) -> Result<(), payload::Error>
where
    P: request::Prepared<'d>,
    F: state::body::Flow<exchange::Accepted<'d>>,
    R: Runtime<'d, Prepared = P, Build = B, Guarded<exchange::Accepted<'d>> = F>,
    E: credit::Evidence,
{
    let key = occupied.key();
    match occupied.get_mut() {
            Entry::Routed { state, link } => {
                let state = NonNull::from(state);
                let link = NonNull::from(link);
                let owner = super::Queue {
                    entries: occupied.table(),
                    selected: (key, unsafe { link.as_ref() }),
                    queue: admission,
                };
                unsafe { keyed::Slot::from_source(depot::raw::Proof::new(owner)) }.remove();
                let (vacant, state) = unsafe { super::raw::take_field(occupied, state) };
                let result = credit.scope(|mut ledger| {
                    unsafe { exchange::raw::Routed::new(state.into_inner(), &mut ledger) }
                        .discard(evidence)
                });
                drop(vacant);
                result
            }
            Entry::Buffered(buffered) => {
                let field = NonNull::from(buffered);
                let (vacant, buffered) = unsafe { super::raw::take_field(occupied, field) };
                let result = credit.scope(|mut ledger| {
                    unsafe { exchange::raw::Closing::new(buffered.into_inner(), &mut ledger) }
                        .discard::<Receiving<'d>, _>(evidence)
                });
                drop(vacant);
                result
            }
            Entry::Streaming { body, link } => {
                let body = NonNull::from(body);
                let link = NonNull::from(link);
                let owner = super::Queue {
                    entries: occupied.table(),
                    selected: (key, unsafe { link.as_ref() }),
                    queue: ready,
                };
                if let Ok(member) = keyed::Slot::try_new(owner) {
                    member.remove();
                }
                credit.scope(|mut ledger| {
                    let loan = unsafe { ledger.bind_mut(&mut *body.as_ptr()) };
                    let vacant = occupied.into_uninit();
                    let loan = unsafe { loan.into_slot() };
                    let result = payload::discard(R::release(loan), &mut ledger, evidence);
                    drop(vacant);
                    result
                })
            }
    }
}

const _: () = {
    assert!(core::mem::size_of::<Schedule>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Schedule>() == core::mem::align_of::<bool>());
};

impl<'a, 'd, P, F, B> Data<'a, 'd, P, F, B>
where
    P: request::Prepared<'d>,
    F: state::body::Flow<exchange::Accepted<'d>>,
{
    pub(in crate::server::task) fn push<R, C: Copy, M: crate::server::state::Transitions<C>>(
        self,
        exchange: Id<C, Key>,
        data: event::DataPayload<resident::Shared<'d>>,
        boundary: Boundary,
        limits: server::Config,
        mode: &mut M,
    ) -> Output<Buffered<'d, P>, errors::Push<R::PushError>>
    where
        R: Runtime<'d, Prepared = P, Build = B, Guarded<exchange::Accepted<'d>> = F>,
    {
        let stream = exchange.stream();
        let Some(mut occupied) = self.entries.entry(stream) else {
            data.discard();
            return Ok(Progress::Idle);
        };
        crate::server::state::Transitions::progress(mode, exchange);
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(exchange));
        }
        let evidence = mode.body(exchange);
        match occupied.get_mut() {
            Entry::Routed { state, .. } => {
                let pushed = self.credit.scope(|mut ledger| {
                    unsafe { exchange::raw::Route::new(state, &mut ledger) }
                        .try_push(evidence, data, limits)
                });
                Self::settle(pushed).map_err(errors::Push::Payload)?;
                if matches!(boundary, Boundary::End) {
                    unsafe { super::raw::finish_route::<R>(state) }
                        .map_err(errors::Push::Payload)?;
                }
                Ok(Progress::Idle)
            }
            Entry::Buffered(buffered) => {
                let pushed = self.credit.scope(|mut ledger| {
                    unsafe {
                        exchange::raw::push_buffered(
                            buffered, &mut ledger, evidence, data, limits,
                        )
                    }
                });
                match pushed {
                    payload::Push::Accepted if matches!(boundary, Boundary::End) => {
                        let field = NonNull::from(buffered);
                        let (vacant, buffered) = unsafe {
                            super::raw::take_field(occupied, field)
                        };
                        let request = buffered.into_inner();
                        drop(vacant);
                        Ok(Progress::Request(request))
                    }
                    pushed => {
                        Self::settle(pushed).map_err(errors::Push::Payload)?;
                        Ok(Progress::Idle)
                    }
                }
            }
            Entry::Streaming { body, link } => {
                let request = limits.request(R::max_body(body));
                let result = self.credit.scope(|mut ledger| {
                    let mut evidence = evidence;
                    let mut loan = unsafe { ledger.bind_mut(&mut *body) };
                    match R::try_push(
                        &mut loan, &mut ledger, &mut evidence, data,
                        request, limits.connection(),
                    ) {
                        stream::Push::Accepted => {
                            if matches!(boundary, Boundary::End) {
                                R::try_end(body).map_err(errors::Push::Input)?;
                            }
                            Ok(true)
                        }
                        stream::Push::Discarded(input) => {
                            let result = match boundary {
                                Boundary::More => Ok(()),
                                Boundary::End => R::try_end(body),
                            };
                            drop(evidence);
                            input.discard();
                            result.map(|()| matches!(boundary, Boundary::End))
                                .map_err(errors::Push::Input)
                        }
                        stream::Push::Refused { input, error } => {
                            drop(evidence);
                            input.discard();
                            Err(errors::Push::Input(error))
                        }
                        stream::Push::Failed(error) => Err(errors::Push::Input(error)),
                        stream::Push::Rejected(error) => Err(errors::Push::Build(error)),
                    }
                });
                let link = NonNull::from(link);
                if matches!(result, Ok(true)) {
                    let owner = super::Queue {
                        entries: occupied.table(),
                        selected: (stream, unsafe { link.as_ref() }),
                        queue: self.ready,
                    };
                    if let Err(vacant) = keyed::Slot::try_new(owner) {
                        vacant.push::<false>();
                    }
                }
                result?;
                Ok(Progress::Streaming)
            }
        }
    }
}

impl<'d, P, F, B, D, X> book::Book<'d, P, F, B, D, X>
where
    P: request::Prepared<'d>,
    F: state::body::Flow<exchange::Accepted<'d>>,
    D: duplex::Session<'d>,
{
    pub(in crate::server::task) fn finish_input<R, C: Copy>(
        &mut self,
        exchange: Id<C, Key>,
        mode: &mut impl life::Mode<C, Key>,
    ) -> Output<Buffered<'d, P>, response::input::Error>
    where
        R: Runtime<'d, Prepared = P, Build = B, Guarded<exchange::Accepted<'d>> = F>,
    {
        let stream = exchange.stream();
        let Some(mut occupied) = self.incoming.entry(stream) else {
            let Some(entry) = self.responses.entry(stream) else {
                return Ok(Progress::Idle);
            };
            mode.observe(life::Event::InputFinished(exchange));
            let mut entry = entry;
            let result = match entry.get_mut() {
                response::Response::Duplex { input } => {
                    let result = input.finish().map_err(response::input::Error::Machine);
                    if result.is_ok() {
                        entry.activate(sark_core::manifold::schedule::Activation::data(None));
                    }
                    response::Duplex::Applied(result)
                }
                value => value.finish(),
            };
            if let response::Duplex::Applied(result) = result {
                result?;
            }
            return Ok(Progress::Idle);
        };
        mode.observe(life::Event::InputFinished(exchange));
        match occupied.get_mut() {
            Entry::Routed { state, .. } => {
                unsafe { super::raw::finish_route::<R>(state) }
                    .map_err(response::input::Error::Input)?;
                Ok(Progress::Idle)
            }
            Entry::Buffered(buffered) => {
                drop(mode.body(exchange));
                let field = NonNull::from(buffered);
                let (vacant, body) = unsafe { super::raw::take_field(occupied, field) };
                let body = body.into_inner();
                drop(vacant);
                Ok(Progress::Request(body))
            }
            Entry::Streaming { body, link } => {
                let event = mode.body(exchange);
                let result = R::try_end(body);
                drop(event);
                result.map_err(|error| {
                    response::input::Error::Input(payload::Error::Body(error))
                })?;
                let link = NonNull::from(link);
                let owner = super::Queue {
                    entries: occupied.table(),
                    selected: (stream, unsafe { link.as_ref() }),
                    queue: &mut self.build_ready,
                };
                if let Err(vacant) = keyed::Slot::try_new(owner) {
                    vacant.push::<false>();
                }
                Ok(Progress::Streaming)
            }
        }
    }
}

impl<'a, 'd, P, F, B> Data<'a, 'd, P, F, B>
where
    P: request::Prepared<'d>,
    F: state::body::Flow<exchange::Accepted<'d>>,
{
    fn settle(
        pushed: payload::Push<event::DataPayload<resident::Shared<'d>>>,
    ) -> Result<(), payload::Error> {
        match pushed {
            payload::Push::Accepted => Ok(()),
            payload::Push::Rejected { input, error } => {
                input.discard();
                Err(error)
            }
        }
    }


}

pub(in crate::server::task) enum Progress<T> {
    Idle,
    Request(T),
    Streaming,
}

// SAFETY: Data permanently pairs the admission FIFO with its direct table.
unsafe impl<'d, P: request::Prepared<'d>, F: state::body::Flow<exchange::Accepted<'d>>, B>
    depot::raw::KeySource<entry::Admission> for &mut Data<'_, 'd, P, F, B>
{
    type Key = Key;
    fn fifo(&self) -> &keyed::Fifo<Key, entry::Admission> {
        self.admission
    }
}
