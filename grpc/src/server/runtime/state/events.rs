use crate::Key;
use crate::{
    Code, FieldPlan, Retained,
    details::Fault,
    protocol::{
        request,
        section::{Destination, seal},
    },
    server::{
        Connection, SEMANTIC, call,
        output::Headers,
        runtime::{run::Failure, state},
    },
};
use dope::{
    core::driver::{
        route::Identity,
        schedule::{app::Permit, clock, ready::Target},
    },
    manifold::network::listener::conn::Id,
};
use o3::{
    base::time::Positive,
    buffer::{resident, storage::Shared},
    depot::{Bounds, map::keyed::exact},
};
use sark_core::{
    body::credit,
    deadline::{self, Book as _},
    life::{self, Mode as _, exchange},
    manifold::{server::drain, stream::Boundary},
};
use sark_h2::{
    conn::{event, machine::ready},
    frame::numbers::ErrorCode,
    server::{
        app, lane,
        task::{
            self, run,
            works::{self, events},
        },
    },
};
use sark_http::field::metadata::{
    block,
    section::{
        rules::{RawSelection, RejectPush},
        state::decode::Head,
    },
};
use std::{borrow::BorrowMut, convert::Infallible, marker::PhantomData, ops::ControlFlow};

pub(super) trait Storage<'a, 'bank: 'a, 'd: 'a, G: call::Application<'d> + 'a>:
    Sized
{
    type Open: Default;
    type Loan: BorrowMut<state::Store<'a, 'bank, 'd, G>>;
    fn current(&mut self) -> Option<&mut state::Store<'a, 'bank, 'd, G>>;
    fn open(self) -> Result<Self::Loan, state::Error>;
    fn opened(_: Self::Loan) -> Self::Open {
        Self::Open::default()
    }
}

impl<'a, 'bank: 'a, 'd, G: call::Application<'d>> Storage<'a, 'bank, 'd, G>
    for &mut state::Store<'a, 'bank, 'd, G>
{
    type Open = ();
    type Loan = Self;
    fn current(&mut self) -> Option<&mut state::Store<'a, 'bank, 'd, G>> {
        Some(self)
    }
    fn open(self) -> Result<Self, state::Error> {
        Ok(self)
    }
}

pub(super) struct Cold<'a, 'bank, 'd, G: call::Application<'d>>(
    pub(super) &'a mut state::Active<'bank, 'd, G>,
);

impl<'a, 'bank: 'a, 'd, G: call::Application<'d>> Storage<'a, 'bank, 'd, G>
    for Cold<'a, 'bank, 'd, G>
{
    type Open = Option<Self::Loan>;
    type Loan = state::Store<'a, 'bank, 'd, G>;
    fn current(&mut self) -> Option<&mut state::Store<'a, 'bank, 'd, G>> {
        None
    }
    fn open(self) -> Result<Self::Loan, state::Error> {
        self.0.open()
    }
    fn opened(store: Self::Loan) -> Self::Open {
        Some(store)
    }
}

pub(super) struct Service<'a, 'bank, 'd, G: call::Application<'d>, S> {
    pub(super) now: clock::Moment<'d>,
    pub(super) storage: S,
    pub(super) store: PhantomData<state::Store<'a, 'bank, 'd, G>>,
}

impl<'a, 'bank: 'a, 'd, G, S> Service<'a, 'bank, 'd, G, S>
where
    G: call::Application<'d>,
    S: Storage<'a, 'bank, 'd, G>,
{
    fn begin<E: event::Evidence>(
        self,
        native: &mut Connection<'d, E, impl RawSelection>,
        key: Key,
        boundary: Boundary,
        head: Retained,
    ) -> Result<S::Open, Failure> {
        let mut loan = self.storage.open().map_err(Failure::Build)?;
        let store = loan.borrow_mut();
        let limits = store.limits;
        'admit: {
            let (selected, position) = match store.rows.pair_select(key) {
                Ok(selected) => selected,
                Err(exact::Refusal::Outside { key, index, limit }) => {
                    return Err(Failure::Readiness {
                        key,
                        cause: Bounds {
                            index,
                            capacity: limit,
                        },
                    });
                }
                Err(exact::Refusal::Held { .. }) => {
                    drop(head);
                    native.egress().cancel(key, ErrorCode::InternalError);
                    break 'admit;
                }
            };
            let head = request::Head::from_owner(head);
            let vacant = match selected {
                ControlFlow::Break((row, full)) => {
                    let code = match head {
                        Err(error) => error.code(),
                        Ok(_) if full => Code::ResourceExhausted,
                        Ok(_) => Code::Internal,
                    };
                    let call = state::Row {
                        deadlines: store.deadlines,
                        io: store.io,
                        position,
                        row,
                        limits,
                    };
                    call.fail::<false, _>(native, code);
                    break 'admit;
                }
                ControlFlow::Continue(vacant) => vacant,
            };
            let head = match head {
                Ok(head) => head,
                Err(error) => {
                    let headers = match error {
                        seal::Error::Stored(Fault::ContentType) => Headers::Unsupported,
                        _ => Headers::Rejected,
                    };
                    call::State::reject(vacant, error.code(), headers);
                    break 'admit;
                }
            };
            if let Some(timeout) = head.timeout() {
                let Ok(timeout) = Positive::try_new(timeout) else {
                    call::State::reject(vacant, Code::DeadlineExceeded, Headers::Rejected);
                    break 'admit;
                };
                let Ok(at) = self.now.try_add(timeout.get()) else {
                    call::State::reject(vacant, Code::Internal, Headers::Rejected);
                    break 'admit;
                };
                let item = deadline::Scheduled::expire(at, deadline::Phase::Total);
                if store.deadlines.schedule(key, item).is_err() {
                    call::State::reject(vacant, Code::Internal, Headers::Rejected);
                    break 'admit;
                }
            }
            match G::route(head) {
                Ok(route) => {
                    call::State::begin(vacant, route, limits.bytes(), boundary);
                    if matches!(boundary, Boundary::End) {
                        position.ready().set(SEMANTIC);
                    }
                }
                Err(code) => call::State::reject(vacant, code, Headers::Rejected),
            }
        }
        Ok(S::opened(loan))
    }
}

impl<'a, 'bank: 'a, 'd, G, X, S> events::Dispatch<'d, X> for Service<'a, 'bank, 'd, G, S>
where
    G: call::Application<'d>,
    X: lane::Plan<'d, Fields = FieldPlan, Evidence = event::Ignore>,
    S: Storage<'a, 'bank, 'd, G>,
{
    type Error = app::Error<Failure>;
    type Open = S::Open;

    fn data<'work>(
        &mut self,
        key: Key,
        delivery: events::Delivery<'_, '_, 'work, 'd, X>,
    ) -> ControlFlow<(), Permit<'work, 'd>> {
        let (native, data, end, permit) = delivery.take()?;
        if let Some(store) = self.storage.current()
            && let Some(mut row) = store.call(key)
        {
            if let Err(code) = row.stage(data, end) {
                row.fail::<false, _>(native, code);
            }
        } else {
            data.discard();
        }
        ControlFlow::Continue(permit)
    }

    fn head(
        self,
        native: &mut Connection<'d, event::Ignore>,
        key: Key,
        head: Head<FieldPlan>,
        end: Boundary,
        _: Permit<'_, 'd>,
    ) -> Result<Self::Open, Self::Error> {
        self.begin(native, key, end, head.into_parts().0)
            .map_err(app::Error::Application)
    }

    fn trailers(
        &mut self,
        native: &mut Connection<'d, event::Ignore>,
        key: Key,
        head: Head<FieldPlan, ()>,
        end: Boundary,
    ) {
        if let Some(store) = self.storage.current()
            && let Some(call) = store.call(key)
        {
            call.trailers(native, head.into_parts().0, end);
        }
    }

    fn reset(
        &mut self,
        native: &mut Connection<'d, event::Ignore>,
        key: Key,
        _: ErrorCode,
        _: Option<Infallible>,
    ) {
        if let Some(store) = self.storage.current()
            && let Some(mut call) = store.call(key)
        {
            let _ = call.clear::<false, _>(native);
            call.row.discard();
        }
    }

    fn retired(&mut self, write: Infallible) {
        match write {}
    }

    fn session(&mut self) -> Option<(X::Conn, &mut X::Mode)> {
        None
    }
}

impl<'a, 'bank: 'a, 'd, G, ID, C, X, S> events::Routes<'d, ID, C, X>
    for Service<'a, 'bank, 'd, G, S>
where
    ID: Identity + 'd,
    G: call::Application<'d> + run::Fallback,
    C: run::Worker<'d, ID>,
    X: lane::Plan<
            'd,
            Conn = Id<'d, ID>,
            Fields = FieldPlan<Destination>,
            Evidence = event::Retirement,
        >,
    S: Storage<'a, 'bank, 'd, G>,
{
    type Error = app::Error<Failure>;
    type Open = S::Open;
    type Stream<'r>
        = state::Row<'r, 'bank, 'd, G>
    where
        Self: 'r;

    fn stream(&mut self, key: Key) -> Option<Self::Stream<'_>> {
        self.storage.current()?.call(key)
    }
    fn head<O: credit::Origin>(
        self,
        head: Head<FieldPlan<Destination>>,
        opening: &mut run::Opening<'_, '_, '_, '_, 'd, C::Incoming<O>, O, X>,
        permit: Permit<'_, 'd>,
        router: &mut works::Router<'_, C, C::Registry, C::Index>,
    ) -> Result<Self::Open, Self::Error> {
        let key = opening.key();
        if matches!(head.selection(), Destination::Grpc) {
            let boundary = opening.boundary();
            self.begin(opening.native, key, boundary, head.into_parts().0)
                .map_err(app::Error::Application)
        } else {
            opening
                .turn
                .mode
                .observe(life::Event::ExchangeOpened(exchange::Id::new(
                    opening.turn.owner,
                    key,
                )));
            if let ControlFlow::Break(code) =
                C::begin_prefix::<_, G, _, _, _>(router, head, opening, permit)?
            {
                opening
                    .book
                    .rejected(opening.native, router, key, code, opening.turn);
            }
            Ok(S::Open::default())
        }
    }
}

type Incoming<'a, 'd, F, E> =
    ready::Incoming<'a, 'd, block::Plan, FieldPlan<F>, Shared<resident::State<'d>>, RejectPush, E>;

pub(super) trait Peer<'d, ID, G, X, F>
where
    G: call::Application<'d>,
    X: lane::Plan<'d, Fields = FieldPlan<F>>,
    F: RawSelection,
{
    const MIXED: bool;

    fn report(&mut self) -> &mut X::Report;

    fn wake(
        &mut self,
        rows: &mut state::Rows<'_, 'd, G>,
        native: &mut Connection<'d, X::Evidence, F>,
        target: Target<'d>,
    );

    fn receive<'a, 'bank: 'a, S>(
        &mut self,
        route: Service<'a, 'bank, 'd, G, S>,
        ready: Incoming<'_, 'd, F, X::Evidence>,
        events: &mut drain::Events<'_, 'd>,
    ) -> Result<ControlFlow<(), S::Open>, app::Error<Failure>>
    where
        'd: 'a,
        G: 'a,
        S: Storage<'a, 'bank, 'd, G>;
}

pub(super) struct Solo<'a, R>(pub(super) &'a mut R);

impl<'d, ID, G, X> Peer<'d, ID, G, X, ()> for Solo<'_, X::Report>
where
    G: call::Application<'d>,
    X: lane::Plan<'d, Fields = FieldPlan, Evidence = event::Ignore>,
{
    const MIXED: bool = false;

    fn report(&mut self) -> &mut X::Report {
        self.0
    }

    fn wake(
        &mut self,
        rows: &mut state::Rows<'_, 'd, G>,
        native: &mut Connection<'d, event::Ignore>,
        _: Target<'d>,
    ) {
        while let Some(wake) = native.poll_wake() {
            rows.wake(wake);
        }
    }

    fn receive<'a, 'bank: 'a, S>(
        &mut self,
        route: Service<'a, 'bank, 'd, G, S>,
        ready: Incoming<'_, 'd, (), event::Ignore>,
        events: &mut drain::Events<'_, 'd>,
    ) -> Result<ControlFlow<(), S::Open>, app::Error<Failure>>
    where
        'd: 'a,
        G: 'a,
        S: Storage<'a, 'bank, 'd, G>,
    {
        <_ as events::Dispatch<'d, X>>::receive(route, ready, events)
    }
}

pub(super) struct Mixed<'a, 'r, 'm, 'w, 'd, ID, C, X>
where
    ID: Identity + 'd,
    C: run::Worker<'d, ID>,
    X: lane::Plan<'d, Conn = Id<'d, ID>>,
{
    pub(super) router: &'a mut works::Router<'r, C, C::Registry, C::Index>,
    pub(super) book: &'a mut run::Requests<'d, C, { task::WORK_LANES }>,
    pub(super) turn: &'a mut run::Turn<'m, 'w, 'd, X>,
}

impl<'d, ID, G, C, X> Peer<'d, ID, G, X, Destination> for Mixed<'_, '_, '_, '_, 'd, ID, C, X>
where
    ID: Identity + 'd,
    G: call::Application<'d> + run::Fallback,
    C: run::Worker<'d, ID>,
    X: lane::Plan<
            'd,
            Conn = Id<'d, ID>,
            Fields = FieldPlan<Destination>,
            Evidence = event::Retirement,
        >,
{
    const MIXED: bool = true;

    fn report(&mut self) -> &mut X::Report {
        self.turn.report
    }

    fn wake(
        &mut self,
        rows: &mut state::Rows<'_, 'd, G>,
        native: &mut Connection<'d, event::Retirement, Destination>,
        target: Target<'d>,
    ) {
        state::wake_rows([rows], self.book, native, target);
    }

    fn receive<'a, 'bank: 'a, S>(
        &mut self,
        route: Service<'a, 'bank, 'd, G, S>,
        ready: Incoming<'_, 'd, Destination, event::Retirement>,
        events: &mut drain::Events<'_, 'd>,
    ) -> Result<ControlFlow<(), S::Open>, app::Error<Failure>>
    where
        'd: 'a,
        G: 'a,
        S: Storage<'a, 'bank, 'd, G>,
    {
        use sark_h2::server::task::works::events::Routes as _;

        route.receive(ready, events, self.book, self.router, self.turn)
    }
}
