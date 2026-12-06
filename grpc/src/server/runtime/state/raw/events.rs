use crate::{
    Code, FieldPlan, Retained, metadata,
    protocol::{request, section::Destination},
    server::{
        Connection, Lease, Marked, call,
        config::Limits,
        runtime::{
            run::Failure,
            state::{self, storage},
        },
    },
};
use dope::{
    core::driver::{
        route::Identity,
        schedule::{app::Permit, clock},
    },
    manifold::network::listener::conn::Id,
};
use o3::{
    base::time::Positive,
    buffer::{self, resident, storage::Shared},
    depot::index::{self, set},
};
use sark_core::{
    life::{self, exchange},
    manifold::{self, schedule, stream::Boundary},
};
use sark_h2::{
    conn::{self, event, machine::ready},
    frame::numbers::ErrorCode,
    server::{
        app,
        task::{
            self, timers,
            works::{self, events},
        },
    },
    stream::Key,
};
use sark_http::field::metadata::block;
use sark_http::field::metadata::section::{
    rules::{RawSelection, RejectPush},
    state::decode::Head,
};
use std::{ops::ControlFlow, ptr};

pub(in crate::server) trait Storage<'a, 'd, R, P: Iterator, T>: Sized {
    type Open: Default;
    fn current(&mut self) -> Option<&mut state::raw::Store<'d, R, P, T>>;
    fn open(self, limits: &Limits) -> Result<&'a mut state::raw::Store<'d, R, P, T>, state::Error>;
    fn opened(_: &'a mut state::raw::Store<'d, R, P, T>) -> Self::Open {
        Self::Open::default()
    }
}

impl<'a, 'd, R: 'a, P: Iterator + 'a, T: 'a> Storage<'a, 'd, R, P, T>
    for &'a mut state::raw::Store<'d, R, P, T>
{
    type Open = ();
    fn current(&mut self) -> Option<&mut state::raw::Store<'d, R, P, T>> {
        Some(self)
    }
    fn open(self, _: &Limits) -> Result<&'a mut state::raw::Store<'d, R, P, T>, state::Error> {
        Ok(self)
    }
}

pub(in crate::server) struct Cold<'a, S>(&'a mut storage::raw::Lazy<S>, app::Capacity);
impl<'a, S> Cold<'a, S> {
    /// # Safety
    /// The borrowed slot is Cold with exactly this capacity.
    pub(in crate::server) unsafe fn new(
        slot: &'a mut storage::raw::Lazy<S>,
        capacity: app::Capacity,
    ) -> Self {
        Self(slot, capacity)
    }
}

impl<'a, 'd: 'a, R: 'a, P: Iterator + 'a, T: 'a> Storage<'a, 'd, R, P, T>
    for Cold<'a, state::raw::Store<'d, R, P, T>>
{
    type Open = Option<&'a mut state::raw::Store<'d, R, P, T>>;
    fn current(&mut self) -> Option<&mut state::raw::Store<'d, R, P, T>> {
        None
    }
    fn open(self, limits: &Limits) -> Result<&'a mut state::raw::Store<'d, R, P, T>, state::Error> {
        unsafe { self.0.insert(limits, self.1) }
    }
    fn opened(store: &'a mut state::raw::Store<'d, R, P, T>) -> Self::Open {
        Some(store)
    }
}

pub(in crate::server) struct Service<'a, 'd, G, S> {
    pub(in crate::server) lease: &'a Lease<'a, G>,
    pub(in crate::server) now: clock::Moment<'d>,
    pub(in crate::server) storage: S,
}

impl<'a, 'd: 'a, G: 'a, P: Iterator + 'a, T: 'a, S> Service<'a, 'd, G, S>
where
    for<'v> &'v P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
    G: call::raw::Application<'d, Producer = P, Trailers = T>,
    S: Storage<'a, 'd, G, P, T>,
{
    fn begin<E: event::Evidence, O: Copy>(
        self,
        native: &mut Connection<'d, E, impl RawSelection>,
        key: Key,
        boundary: Boundary,
        head: Retained,
        owner: O,
        report: &mut impl app::Diagnostic<Failure, O>,
    ) -> Result<S::Open, Failure> {
        let (marked, limits) = self.lease.parts();
        let store = self.storage.open(limits).map_err(Failure::Build)?;
        'admit: {
            let ready = match marked.try_entry(index::Ordinal::new(manifold::raw::Key::slot(key))) {
                Ok(ready) => ready,
                Err(cause) => return Err(Failure::Readiness { key, cause }),
            };
            let head = request::Head::from_owner(head);
            let active = store.rows.len();
            let limit = store.rows.capacity();
            let full = active >= limit;
            let selected = match store.rows.select(key) {
                Ok(selected) => selected,
                Err(schedule::Insert::Occupied { .. }) => {
                    native.egress().cancel(key, ErrorCode::InternalError);
                    break 'admit;
                }
                Err(schedule::Insert::Excluded { .. } | schedule::Insert::Full { .. }) => {
                    native.egress().cancel(key, ErrorCode::InternalError);
                    let failure = if full {
                        Failure::Capacity {
                            stream: key,
                            active,
                            limit,
                        }
                    } else {
                        Failure::Occupied { stream: key }
                    };
                    report.diagnostic(owner, app::Error::Application(failure));
                    break 'admit;
                }
            };
            let vacant = match selected {
                ControlFlow::Break(entry) => {
                    let code = match head {
                        Err(error) => error.code(),
                        Ok(_) if full => Code::ResourceExhausted,
                        Ok(_) => Code::Internal,
                    };
                    state::raw::Store::fail(&mut store.io, entry, ready, native, code);
                    break 'admit;
                }
                ControlFlow::Continue(vacant) => vacant,
            };
            let head = match head {
                Ok(head) => head,
                Err(error) => {
                    call::raw::State::reject(vacant, error.code());
                    break 'admit;
                }
            };
            let deadline = match head.timeout() {
                Some(timeout) => match Positive::try_new(timeout) {
                    Ok(timeout) => store.io.try_deadline(key, self.now, timeout),
                    Err(_) => Err(Code::DeadlineExceeded),
                },
                None => Ok(()),
            };
            if let Err(code) = deadline {
                call::raw::State::reject(vacant, code);
                break 'admit;
            }
            match G::route(head) {
                Ok(route) => {
                    call::raw::State::begin(vacant, route, limits.bytes(), boundary);
                    if matches!(boundary, Boundary::End) {
                        ready.set(set::Id::at::<0>());
                    }
                }
                Err(code) => call::raw::State::reject(vacant, code),
            }
        }
        Ok(S::opened(store))
    }

    /// # Safety
    /// The admitted event, lease, storage and report owner belong to this connection.
    pub(in crate::server) unsafe fn dispatch<O: Copy>(
        mut self,
        mut ready: ready::raw::Incoming<
            '_,
            'd,
            block::Plan,
            FieldPlan,
            Shared<resident::State<'d>>,
            RejectPush,
            event::Ignore,
        >,
        owner: O,
        report: &mut impl app::Diagnostic<Failure, O>,
    ) -> Result<S::Open, Failure> {
        let (marked, limits) = self.lease.parts();
        match unsafe { ready.get_mut() } {
            event::Event::Head {
                stream_id: key,
                head,
                boundary,
            } => {
                let (key, boundary, head) = (*key, *boundary, unsafe { ptr::read(head) });
                let native =
                    unsafe { ready.finish::<false>((boundary == Boundary::End).then_some(key)) };
                return self.begin(native, key, boundary, head.into_parts().0, owner, report);
            }
            event::Event::Data {
                stream_id: key,
                data,
                boundary,
            } if let Some(store) = self.storage.current() => {
                let (key, boundary, data) = (*key, *boundary, unsafe { ptr::read(data) });
                let native =
                    unsafe { ready.finish::<false>((boundary == Boundary::End).then_some(key)) };
                if let Some(row) = store.rows.entry(key) {
                    unsafe {
                        state::raw::Store::data(
                            &mut store.io,
                            row,
                            marked,
                            native,
                            limits,
                            data,
                            boundary,
                        )
                    };
                }
            }
            event::Event::Trailers {
                stream_id: key,
                head,
                boundary,
            } if let Some(store) = self.storage.current() => {
                let (key, boundary, head) = (*key, *boundary, unsafe { ptr::read(head) });
                let native =
                    unsafe { ready.finish::<false>((boundary == Boundary::End).then_some(key)) };
                if let Some(row) = store.rows.entry(key) {
                    unsafe {
                        state::raw::Store::trailers(
                            &mut store.io,
                            row,
                            marked,
                            native,
                            head.into_parts().0,
                            boundary,
                        )
                    };
                }
            }
            event::Event::StreamReset { stream_id: key, .. }
                if let Some(store) = self.storage.current() =>
            {
                let key = *key;
                let native = unsafe { ready.finish::<true>(Some(key)) };
                if let Some(row) = store.rows.entry(key) {
                    unsafe { state::raw::Store::discard(&mut store.io, row, marked, native) };
                }
            }
            _ => {
                ready.discard();
            }
        }
        Ok(S::Open::default())
    }
}

pub(in crate::server) struct Stream<'a, 'd, R, P: Iterator, T> {
    io: &'a mut state::raw::Io<'d>,
    row: schedule::Occupied<'a, Key, call::raw::State<'d, R, P, Code, T>, conn::DataBlock>,
    ready: &'a Marked,
    limits: &'a Limits,
}

impl<'d, R, P: Iterator, T> events::Stream<'d, FieldPlan<Destination>> for Stream<'_, 'd, R, P, T>
where
    for<'value> &'value P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
{
    fn data(
        self,
        native: &mut Connection<'d, event::Retirement, Destination>,
        data: event::raw::DataPayload<'d>,
        boundary: Boundary,
    ) {
        unsafe {
            state::raw::Store::data(
                self.io,
                self.row,
                self.ready,
                native,
                self.limits,
                data,
                boundary,
            )
        };
    }
    fn trailers(
        self,
        native: &mut Connection<'d, event::Retirement, Destination>,
        head: Head<FieldPlan<Destination>, ()>,
        boundary: Boundary,
    ) {
        unsafe {
            state::raw::Store::trailers(
                self.io,
                self.row,
                self.ready,
                native,
                head.into_parts().0,
                boundary,
            )
        };
    }
    fn reset(self, native: &mut Connection<'d, event::Retirement, Destination>) {
        unsafe { state::raw::Store::discard(self.io, self.row, self.ready, native) };
    }
}

impl<'a, 'd: 'a, G: 'a, P: Iterator + 'a, T: 'a, ID, C, M, D, S>
    events::raw::Routes<'d, ID, C, M, D> for Service<'a, 'd, G, S>
where
    for<'v> &'v P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
    ID: Identity + 'd,
    G: call::raw::Application<'d, Producer = P, Trailers = T>,
    C: task::raw::Worker<'d, ID>,
    M: life::Mode<Id<'d, ID>, Key, Observer: timers::Transitions>,
    D: app::Diagnostic<Failure, Id<'d, ID>>,
    S: Storage<'a, 'd, G, P, T>,
{
    type Fields = FieldPlan<Destination>;
    type Error = app::Error<Failure>;
    type Open = S::Open;
    type Stream<'r>
        = Stream<'r, 'd, G, P, T>
    where
        Self: 'r;

    fn stream(&mut self, key: Key) -> Option<Self::Stream<'_>> {
        let store = self.storage.current()?;
        let (ready, limits) = self.lease.parts();
        Some(Stream {
            row: store.rows.entry(key)?,
            io: &mut store.io,
            ready,
            limits,
        })
    }
    fn head(
        self,
        head: Head<FieldPlan<Destination>>,
        opening: &mut task::raw::Opening<
            '_,
            '_,
            '_,
            'd,
            C::Incoming,
            FieldPlan<Destination>,
            event::Retirement,
            Id<'d, ID>,
            M,
            D,
        >,
        permit: Permit<'_, 'd>,
        router: &mut works::Router<'_, C, C::Registry, C::Index>,
    ) -> Result<Self::Open, Self::Error> {
        let key = opening.key();
        if matches!(head.selection(), Destination::Grpc) {
            let boundary = opening.boundary();
            self.begin(
                opening.native,
                key,
                boundary,
                head.into_parts().0,
                opening.turn.owner,
                opening.turn.report,
            )
            .map_err(app::Error::Application)
        } else {
            opening
                .turn
                .mode
                .observe(life::Event::ExchangeOpened(exchange::Id::new(
                    opening.turn.owner,
                    key,
                )));
            if let ControlFlow::Break(code) = C::begin_prefix(router, head, opening, permit)? {
                opening
                    .book
                    .rejected(opening.native, router, key, code, opening.turn);
            }
            Ok(S::Open::default())
        }
    }
}
