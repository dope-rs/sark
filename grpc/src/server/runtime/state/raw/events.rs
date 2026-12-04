use crate::{
    Code, metadata,
    protocol::section::{Destination, Plan},
    server::{
        Bank, Connection, Marked, call,
        config::Limits,
        runtime::{
            run::Failure,
            state::{self, storage},
        },
    },
};
use dope::{
    core::driver::{route::Identity, schedule::clock},
    manifold::network::listener::conn::Id,
};
use o3::buffer;
use sark_core::{
    life::{self, exchange},
    manifold::{schedule, stream::Boundary},
};
use sark_h2::{
    conn::{self, event},
    server::{
        self, app,
        task::{self, timers, works::events},
    },
    stream::Key,
};
use sark_http::field::metadata::section::state::decode::Head;
use std::{ops::ControlFlow, pin::Pin};

pub(super) trait Storage<'a, 'd, R, P: Iterator, T>: Sized {
    type Open: Default;
    fn current(&mut self) -> Option<&mut state::raw::Store<'d, R, P, T>>;
    fn open(self, limits: &Limits) -> Result<&'a mut state::raw::Store<'d, R, P, T>, state::Error>;
    fn opened(_: &'a mut state::raw::Store<'d, R, P, T>) -> Self::Open {
        Self::Open::default()
    }
}

impl<'a, 'd: 'a, R: 'a, P: Iterator + 'a, T: 'a> Storage<'a, 'd, R, P, T>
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

pub(super) struct Cold<'a, S>(&'a mut storage::raw::Lazy<S>, app::Capacity);
impl<'a, S> Cold<'a, S> {
    /// # Safety
    /// The borrowed slot is Cold with exactly this capacity.
    pub(super) unsafe fn new(slot: &'a mut storage::raw::Lazy<S>, capacity: app::Capacity) -> Self {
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

pub(super) struct Service<'a, 'd, G, S> {
    pub(super) bank: &'a Bank<G>,
    pub(super) ready: &'a Marked,
    pub(super) now: clock::Moment<'d>,
    pub(super) storage: S,
}

pub(super) struct Stream<'a, 'd, R, P: Iterator, T> {
    io: &'a mut state::raw::Io<'d>,
    row: schedule::Occupied<'a, Key, call::raw::State<'d, R, P, Code, T>, conn::DataBlock>,
    ready: &'a Marked,
    limits: &'a Limits,
}

impl<'d, R, P: Iterator, T> events::Stream<'d, Plan<Destination>> for Stream<'_, 'd, R, P, T>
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
        head: Head<Plan<Destination>, ()>,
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

impl<'a, 'd: 'a, R: 'a, P: Iterator + 'a, T: 'a, ID, G, C, M, D, S>
    events::raw::Routes<'d, ID, C, M, D> for Service<'a, 'd, G, S>
where
    for<'v> &'v P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
    ID: Identity + 'd,
    G: call::raw::Application<'d, Call = call::raw::State<'d, R, P, Code, T>>,
    C: task::raw::Worker<'d, ID>,
    M: life::Mode<Id<'d, ID>, Key, Observer: timers::Transitions>,
    D: app::Diagnostic<Failure, Id<'d, ID>>,
    S: Storage<'a, 'd, R, P, T>,
{
    type Fields = Plan<Destination>;
    type Error = app::Error<Failure>;
    type Open = S::Open;
    type Stream<'r>
        = Stream<'r, 'd, R, P, T>
    where
        Self: 'r;

    fn stream(&mut self, key: Key) -> Option<Self::Stream<'_>> {
        let store = self.storage.current()?;
        Some(Stream {
            row: store.rows.entry(key)?,
            io: &mut store.io,
            ready: self.ready,
            limits: &self.bank.limits,
        })
    }
    fn head(
        self,
        head: Head<Plan<Destination>>,
        key: Key,
        boundary: Boundary,
        native: &mut Connection<'d, event::Retirement, Destination>,
        mut core: Pin<&mut C>,
        book: &mut task::raw::Requests<C::Incoming, 9>,
        registry: &mut C::Registry,
        index: &mut C::Index,
        limits: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, Id<'d, ID>, M, D>,
    ) -> Result<Self::Open, Self::Error> {
        if matches!(head.selection().as_ref(), Destination::Grpc) {
            let config = &self.bank.limits;
            let store = self
                .storage
                .open(config)
                .map_err(Failure::Build)
                .map_err(app::Error::Application)?;
            unsafe {
                store.initial::<G, _, _, _>(
                    self.ready,
                    native,
                    config,
                    self.now,
                    key,
                    boundary,
                    head.into_parts().0,
                    turn.owner,
                    turn.report,
                )
            }
            .map_err(app::Error::Application)?;
            Ok(S::opened(store))
        } else {
            turn.mode
                .observe(life::Event::ExchangeOpened(exchange::Id::new(
                    turn.owner, key,
                )));
            if let ControlFlow::Break(code) = core.as_mut().begin_prefix(
                head, book, native, key, boundary, registry, index, limits, turn,
            )? {
                book.rejected(
                    native, core, registry, index, turn.owner, key, code, turn.mode,
                );
            }
            Ok(S::Open::default())
        }
    }
}
