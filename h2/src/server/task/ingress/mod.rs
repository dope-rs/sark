use std::{num::NonZero, pin::Pin, ptr::NonNull};

use o3::{
    depot,
    depot::{
        index::Initialized,
        map::direct,
        queue::{indexed::keyed, links},
    },
};
use sark_core::{
    body::{
        credit,
        stream::Drive,
    },
    decode::{request, state},
};
use variant::Variant;

use crate::{
    server::{
        state::exchange,
        task::ingress::entry::Entry,
    },
    stream,
};

type Occupied<'a, 'd, P, F, B, Q = ()> = direct::Occupied<'a, stream::Key, Entry<'d, P, F, B>, Q>;
type Vacancy<'a, 'd, P, F, B, Q = ()> = direct::Vacant<'a, stream::Key, Entry<'d, P, F, B>, Q>;
type Removed<S, T, Q> = (S, T, keyed::Link<stream::Key, Q>);

mod data;
pub(in crate::server::task) mod entry;
pub(super) mod errors;
pub(super) mod raw;
mod variant;

pub(super) use data::{Data, Progress, Schedule, discard};
pub(in crate::server::task) use crate::server::state::exchange::{Buffered, Receiving};

pub(super) struct Queue<'a, E, Q> {
    entries: &'a direct::Table<stream::Key, E>,
    selected: (stream::Key, &'a keyed::Link<stream::Key, Q>),
    queue: &'a mut keyed::Fifo<stream::Key, Q>,
}

type Routes<'a, E> = Queue<'a, E, entry::Admission>;
pub(super) type Streams<'a, E> = Queue<'a, E, entry::Build>;

impl<'a, E, Q> Queue<'a, E, Q> {
    fn selected<M>(
        vacant: &'a direct::Vacant<'_, stream::Key, E, M>,
        link: &'a keyed::Link<stream::Key, Q>,
        queue: &'a mut keyed::Fifo<stream::Key, Q>,
    ) -> Self {
        Self {
            entries: vacant.table(),
            selected: (vacant.key(), link),
            queue,
        }
    }

    fn push(
        vacant: &direct::Vacant<'_, stream::Key, E>,
        queue: &mut keyed::Fifo<stream::Key, Q>,
    ) -> keyed::Link<stream::Key, Q>
    where
        Q: Variant<E>,
    {
        let link = keyed::Link::from(links::Index::from(vacant.key()));
        let owner = Queue::selected(vacant, &link, queue);
        // SAFETY: the fresh link is detached, and the original FIFO owns its neighbors.
        unsafe { keyed::Slot::<_, _, false>::from_source(depot::raw::Proof::new(owner)) }
            .push::<false>();
        link
    }
}

impl<'d, P: request::Prepared<'d>, F: state::body::Flow<exchange::Accepted<'d>>, B>
    Routes<'_, Entry<'d, P, F, B>>
{
    fn insert(
        vacant: Vacancy<'_, 'd, P, F, B>,
        queue: &mut keyed::Fifo<stream::Key, entry::Admission>,
        state: request::Guarded<F>,
    ) {
        let link = Self::push(&vacant, queue);
        vacant.insert(Entry::Routed { state, link });
    }

    fn remove<Q>(
        vacant: Vacancy<'_, 'd, P, F, B, Q>,
        link: &keyed::Link<stream::Key, entry::Admission>,
        queue: &mut keyed::Fifo<stream::Key, entry::Admission>,
    ) {
        let owner = Routes::selected(&vacant, link, queue);
        // SAFETY: every routed state is an admission member until this consuming removal.
        unsafe { keyed::Slot::from_source(depot::raw::Proof::new(owner)) }.remove();
    }
}

impl<'a, 'd, P: request::Prepared<'d>, F: state::body::Flow<exchange::Accepted<'d>>, B>
    Streams<'a, Entry<'d, P, F, B>>
{
    pub(in crate::server::task) fn insert(
        vacant: Vacancy<'a, 'd, P, F, B>,
        queue: &'a mut keyed::Fifo<stream::Key, entry::Build>,
        body: B,
        schedule: Schedule,
    ) -> Turn<'a, 'd, P, F, B> {
        let link = match schedule {
            Schedule::Ready => Self::push(&vacant, queue),
            Schedule::Idle => keyed::Link::from(links::Index::from(vacant.key())),
        };
        let mut occupied = vacant.insert(Entry::Streaming { body, link });
        let (body, link) = unsafe { entry::Build::parts(&mut occupied) };
        Turn { occupied, body, link, queue }
    }
}

// SAFETY: Build permanently pairs the streaming FIFO with its direct table.
unsafe impl<'d, P: request::Prepared<'d>, F: state::body::Flow<exchange::Accepted<'d>>, B>
    depot::raw::KeySource<entry::Build> for Build<'_, 'd, P, F, B>
{
    type Key = stream::Key;
    fn fifo(&self) -> &keyed::Fifo<stream::Key, entry::Build> {
        self.ready
    }
}

// SAFETY: the exact table, selected link, and original FIFO remain borrowed in the same plane.
unsafe impl<E, Q: Variant<E>> depot::raw::KeyOwner<Q> for Queue<'_, E, Q> {
    type Key = stream::Key;
    type Fifo = keyed::Fifo<stream::Key, Q>;
    fn parts(&self) -> (stream::Key, &keyed::Link<stream::Key, Q>) {
        self.selected
    }
    fn fifo(&self) -> &Self::Fifo {
        self.queue
    }
    fn link(
        live: depot::raw::Proof<(&Self, links::Index), Initialized<Q>>,
    ) -> &keyed::Link<stream::Key, Q> {
        let live = unsafe { live.map(|(owner, index)| (owner.entries, index)) };
        Q::link(live)
    }
}

pub(super) struct Turn<'a, 'd, P: request::Prepared<'d>, F: state::body::Flow<exchange::Accepted<'d>>, B, Q = ()> {
    occupied: Occupied<'a, 'd, P, F, B, Q>,
    body: NonNull<B>,
    link: NonNull<keyed::Link<stream::Key, entry::Build>>,
    queue: &'a mut keyed::Fifo<stream::Key, entry::Build>,
}

impl<'a, 'd, P: request::Prepared<'d>, F: state::body::Flow<exchange::Accepted<'d>>, B, Q>
    Turn<'a, 'd, P, F, B, Q>
{
    fn select(
        mut occupied: Occupied<'a, 'd, P, F, B, Q>,
        queue: &'a mut keyed::Fifo<stream::Key, entry::Build>,
    ) -> Option<Self> {
        let Entry::Streaming { body, link } = occupied.get_mut() else {
            return None;
        };
        let body = NonNull::from(body);
        let link = NonNull::from(link);
        Some(Self { occupied, body, link, queue })
    }

    pub(in crate::server::task) fn key(&self) -> stream::Key {
        self.occupied.key()
    }

    pub(in crate::server::task) fn drive<ID, R, M, Fm>(
        mut self,
        credit: &mut credit::raw::Account,
        budget: NonZero<usize>,
        mut router: Pin<&mut R>,
        tasks: &mut super::registry::Table<'d, ID, R::Task>,
        index: &mut super::registry::Index,
        connection: dope::manifold::network::listener::conn::Id<'d, ID>,
        parent: dope::core::driver::schedule::ready::Target<'d>,
        mode: &mut M,
        native: &mut crate::conn::machine::Connection<
            crate::ServerRole, Fm, o3::buffer::resident::Shared<'d>,
        >,
        responses: &mut sark_core::manifold::schedule::Runtime<
            stream::Key, super::Resident<'d, R>, crate::conn::DataBlock,
        >,
    ) -> Option<(stream::Key, crate::frame::numbers::ErrorCode)>
    where
        ID: dope::core::driver::route::Identity + 'd,
        Fm: sark_http::field::metadata::section::rules::Policy,
        R: sark_core::manifold::task::app::Runtime<
            'd, Prepared = P, Build = B, Target = super::Target<'d, ID>
        >,
        M: crate::server::state::Transitions<
            dope::manifold::network::listener::conn::Id<'d, ID>
        >,
    {
        use dope::core::driver::schedule::ready::task::owner;
        use sark_core::life::{self, Observer as _};
        let key = self.key();
        let call = super::identify(connection, key);
        credit.scope(|mut ledger| {
            let mut evidence = mode.body(call);
            let loan = unsafe { ledger.bind_mut(&mut *self.body.as_ptr()) };
            let error = 'building: { match R::try_step(loan, &mut ledger, &mut evidence, budget) {
                Drive::Pending => {
                    unsafe { keyed::Slot::from_source(depot::raw::Proof::new(&mut self)) }
                        .move_to_back();
                    return None;
                }
                Drive::NeedInput => {
                    unsafe { keyed::Slot::from_source(depot::raw::Proof::new(&mut self)) }
                        .remove();
                    return None;
                }
                Drive::Failed { loan, error } => {
                    drop(loan);
                    drop(evidence);
                    errors::Build::Step(error)
                }
                Drive::Ready(ready) => {
                    unsafe { keyed::Slot::from_source(depot::raw::Proof::new(&mut self)) }
                        .remove();
                    let ready = {
                        match R::try_admit(ready, &mut ledger, evidence) {
                            Ok(ready) => ready,
                            Err((loan, evidence, error)) => {
                                let vacant = self.occupied.into_uninit();
                                let loan = unsafe { loan.into_slot() };
                                let release = R::release(loan).try_abandon(&mut ledger, evidence);
                                drop(vacant);
                                break 'building errors::Build::rejected(error, release);
                            }
                        }
                    };
                    let vacant = self.occupied.into_uninit();
                    let ready = unsafe { ready.into_slot() };
                    crate::server::state::Transitions::started(mode, call);
                    let task = tasks.vacant(index, connection, key);
                    let result = match task {
                        Ok(task) => {
                            let (target, task) = task.target();
                            match R::try_built(
                                router.as_mut(), ready, target,
                                owner::Owner::from(connection), parent,
                            ) {
                                Ok(value) => { task.insert(value); Ok(()) }
                                Err(error) => Err(errors::reject_code(R::rejection(&error))),
                            }
                        }
                        Err(error) => {
                            drop(task);
                            super::app::reset_output(
                                router.as_mut(), tasks, index, connection,
                                native, responses, mode, key, error.code(),
                            );
                            R::drop_ready(ready);
                            drop(vacant);
                            return None;
                        }
                    };
                    drop(vacant);
                    return match result {
                        Ok(()) => {
                            mode.observe(life::Event::TaskAdmitted(call));
                            None
                        }
                        Err(error) => Some((key, error)),
                    };
                }
                Drive::Rejected { loan, error } => {
                    unsafe { keyed::Slot::from_source(depot::raw::Proof::new(&mut self)) }
                        .remove();
                    let vacant = self.occupied.into_uninit();
                    let loan = unsafe { loan.into_slot() };
                    let release = R::release(loan).try_abandon(&mut ledger, evidence);
                    drop(vacant);
                    errors::Build::rejected(error, release)
                }
            } };
            if let Some(observer) = mode.observer() {
                match &error {
                    errors::Build::Step(error) => observer.diagnostic(error),
                    errors::Build::Admit(error) => observer.diagnostic(error),
                    errors::Build::AdmitRelease { error, release } =>
                        observer.diagnostic(&(error, release)),
                }
            }
            Some((key, error.code::<R>()))
        })
    }
}

unsafe impl<'d, P: request::Prepared<'d>, F: state::body::Flow<exchange::Accepted<'d>>, B, Q>
    depot::raw::KeyOwner<entry::Build> for &mut Turn<'_, 'd, P, F, B, Q>
{
    type Key = stream::Key;
    type Fifo = keyed::Fifo<stream::Key, entry::Build>;

    fn parts(&self) -> (stream::Key, &keyed::Link<stream::Key, entry::Build>) {
        (self.occupied.key(), unsafe { self.link.as_ref() })
    }

    fn fifo(&self) -> &Self::Fifo { self.queue }

    fn link(
        live: depot::raw::Proof<(&Self, links::Index), Initialized<entry::Build>>,
    ) -> &keyed::Link<stream::Key, entry::Build> {
        let live = unsafe { live.map(|(owner, index)| (owner.occupied.table(), index)) };
        entry::Build::link(live)
    }
}

pub(super) struct Build<'a, 'd, P, F, B>
where
    P: request::Prepared<'d>,
    F: state::body::Flow<exchange::Accepted<'d>>,
{

    entries: &'a mut direct::Table<stream::Key, Entry<'d, P, F, B>>,
    ready: &'a mut keyed::Fifo<stream::Key, entry::Build>,
    credit: &'a mut credit::raw::Account,
}

impl<'a, 'd, P, F, B> Build<'a, 'd, P, F, B>
where
    P: request::Prepared<'d>,
    F: state::body::Flow<exchange::Accepted<'d>>,
{
    pub(in crate::server::task) fn first(
        self,
    ) -> Option<(Turn<'a, 'd, P, F, B, entry::Build>, &'a mut credit::raw::Account)> {
        let live = keyed::Fifo::first(self)?;
        let live = unsafe {
            live.map(|(build, index)| {
                ((build.entries, (build.ready, build.credit)), index)
            })
        };
        let (mut occupied, (queue, credit)) = direct::Occupied::from_live(live);
        let (body, link) = unsafe { entry::Build::parts(&mut occupied) };
        Some((Turn { occupied, body, link, queue }, credit))
    }

    pub(in crate::server::task) fn select(
        self,
        key: stream::Key,
    ) -> Option<(Turn<'a, 'd, P, F, B>, &'a mut credit::raw::Account)> {
        let occupied = self.entries.entry(key)?;
        let mut selected = Turn::select(occupied, self.ready)?;
        if keyed::Slot::try_new(&mut selected).is_err() {
            return None;
        }
        Some((selected, self.credit))
    }
}
