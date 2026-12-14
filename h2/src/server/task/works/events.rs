use crate::{
    Key,
    conn::{self, event},
    frame::numbers,
    server::{
        Connection, Incoming, app, lane, response,
        runtime::input,
        task::{
            WORK_LANES, run,
            works::{self, BUILD_LANE},
        },
    },
};
use dope::{
    core::driver::{route::Identity, schedule::app::Permit},
    manifold::network::{listener::conn::Id, wire},
};
use o3::depot::array::Index;
use sark_core::{
    body::credit,
    http::{
        field::metadata::section::{rules, state::decode::Head},
        owner::cause,
    },
    life::{self, Mode as _, exchange},
    manifold::{
        deadline::control::Transitions, schedule::seat::Occupied, server::drain::Events,
        stream::Boundary,
    },
};
use std::{convert::Infallible, mem, ops::ControlFlow, task::Poll};

pub trait Stream<'d, F: rules::Policy, E: event::Evidence>: Sized {
    fn data(self, conn: &mut Connection<'d, F, E>, data: event::DataPayload<'d>, end: Boundary);
    fn trailers(self, conn: &mut Connection<'d, F, E>, head: Head<F, ()>, end: Boundary);
    fn reset(self, conn: &mut Connection<'d, F, E>);
}

impl<'d, F: rules::Policy> Stream<'d, F, event::Retirement> for Infallible {
    fn data(self, _: &mut Connection<'d, F>, _: event::DataPayload<'d>, _: Boundary) {
        match self {}
    }
    fn trailers(self, _: &mut Connection<'d, F>, _: Head<F, ()>, _: Boundary) {
        match self {}
    }
    fn reset(self, _: &mut Connection<'d, F>) {
        match self {}
    }
}

pub struct Delivery<'r, 'a, 'work, 'd, X: lane::Plan<'d>> {
    ready: Incoming<'r, 'd, X::Fields, X::Evidence>,
    events: &'a mut Events<'work, 'd>,
    end: Boundary,
}

type Delivered<'r, 'work, 'd, F, E> = (
    &'r mut Connection<'d, F, E>,
    event::DataPayload<'d>,
    Boundary,
    Permit<'work, 'd>,
);

impl<'r, 'work, 'd, X: lane::Plan<'d>> Delivery<'r, '_, 'work, 'd, X> {
    pub fn take(self) -> ControlFlow<(), Delivered<'r, 'work, 'd, X::Fields, X::Evidence>> {
        let Some(permit) = self.events.permit() else {
            return ControlFlow::Break(());
        };
        let Ok((data, native)) = self.ready.finish_data() else {
            unreachable!("data")
        };
        ControlFlow::Continue((native, data, self.end, permit))
    }
}

pub trait Dispatch<'d, X: lane::Plan<'d>>: Sized {
    type Error: From<conn::Error>;
    type Open: Default;

    fn data<'work>(
        &mut self,
        key: Key,
        delivery: Delivery<'_, '_, 'work, 'd, X>,
    ) -> ControlFlow<(), Permit<'work, 'd>>;
    fn head(
        self,
        native: &mut Connection<'d, X::Fields, X::Evidence>,
        key: Key,
        head: Head<X::Fields>,
        end: Boundary,
        permit: Permit<'_, 'd>,
    ) -> Result<Self::Open, Self::Error>;
    fn trailers(
        &mut self,
        native: &mut Connection<'d, X::Fields, X::Evidence>,
        key: Key,
        head: Head<X::Fields, ()>,
        end: Boundary,
    );
    fn reset(
        &mut self,
        native: &mut Connection<'d, X::Fields, X::Evidence>,
        key: Key,
        code: numbers::ErrorCode,
        retired: Option<<X::Evidence as event::Evidence>::Retired>,
    );
    fn retired(&mut self, write: <X::Evidence as event::Evidence>::Retired);
    fn session(&mut self) -> Option<(X::Conn, &mut X::Mode)>;

    fn receive(
        mut self,
        ready: Incoming<'_, 'd, X::Fields, X::Evidence>,
        events: &mut Events<'_, 'd>,
    ) -> Result<ControlFlow<(), Self::Open>, Self::Error> {
        if let event::Event::Data {
            stream_id: key,
            boundary,
            ..
        } = ready.get()
        {
            let (key, end) = (*key, *boundary);
            if self.data(key, Delivery { ready, events, end }).is_break() {
                return Ok(ControlFlow::Break(()));
            }
            return Ok(ControlFlow::Continue(Self::Open::default()));
        }
        let Some(permit) = events.permit() else {
            return Ok(ControlFlow::Break(()));
        };
        if X::Mode::ENABLED
            && let event::Event::StreamReset {
                validation: Some(cause),
                ..
            } = ready.get()
            && let Some((_, mode)) = self.session()
        {
            mode.diagnostic(cause);
        }
        let (event, native) = ready.consume();
        match event {
            event::Event::Head {
                stream_id: key,
                head,
                boundary,
            } => {
                return self
                    .head(native, key, head, boundary, permit)
                    .map(ControlFlow::Continue);
            }
            event::Event::Trailers {
                stream_id: key,
                head,
                boundary,
            } => self.trailers(native, key, head, boundary),
            event::Event::StreamReset {
                stream_id: key,
                error,
                retired,
                ..
            } => self.reset(native, key, error, retired),
            event::Event::EgressRetired { write } => self.retired(write),
            event::Event::PrefaceComplete => {
                if let Some((owner, mode)) = self.session() {
                    mode.observe(life::Event::SessionEstablished(owner));
                }
            }
            event::Event::GoAway { .. }
            | event::Event::PushPromise { .. }
            | event::Event::SettingsApplied
            | event::Event::SettingsAck
            | event::Event::Ping { .. } => {}
            event::Event::Data { .. } => unreachable!("data"),
        }
        Ok(ControlFlow::Continue(Self::Open::default()))
    }
}

pub(in crate::server) fn drain<'s, 'w, 'd, ID, W, X, D>(
    input: &mut input::Ingress<
        '_,
        's,
        'w,
        'd,
        ID,
        impl app::Spec<'d, ID, Fields = X::Fields, Evidence = X::Evidence>,
        W,
    >,
    events: &mut Events<'_, 'd>,
    direct: &mut D,
    parsed: &mut Result<Poll<()>, conn::Error>,
) -> Result<ControlFlow<()>, conn::Error>
where
    'd: 'w,
    ID: Identity + 'd,
    W: wire::Spec + 'w,
    X: lane::Plan<'d, Conn = Id<'d, ID>>,
    for<'a> (&'a mut D, ()): Dispatch<'d, X, Open = (), Error = conn::Error>,
{
    while let Some(ready) = input.next_event(parsed) {
        if (&mut *direct, ()).receive(ready, events)?.is_break() {
            return Ok(ControlFlow::Break(()));
        }
    }
    if let Err(error) = parsed
        && !error.is_pressure()
    {
        let _ = mem::replace(parsed, Ok(Poll::Pending))?;
    }
    Ok(ControlFlow::Continue(()))
}

pub trait Routes<'d, ID, R, X>: Sized
where
    ID: Identity + 'd,
    R: run::Worker<'d, ID>,
    X: lane::Plan<'d, Conn = Id<'d, ID>, Evidence = event::Retirement>,
{
    type Error: From<conn::Error>;
    type Open: Default;
    type Stream<'a>: Stream<'d, X::Fields, X::Evidence>
    where
        Self: 'a;

    fn stream(&mut self, key: Key) -> Option<Self::Stream<'_>>;

    fn head<O: credit::Origin>(
        self,
        head: Head<X::Fields>,
        opening: &mut run::Opening<'_, '_, '_, '_, 'd, R::Incoming<O>, O, X>,
        permit: Permit<'_, 'd>,
        router: &mut works::Router<'_, R, R::Registry, R::Index>,
    ) -> Result<Self::Open, Self::Error>;
}

pub struct Session<'a, 'b, 'r, 'm, 'w, 'd, ID, R, O: credit::Origin, X>
where
    ID: Identity + 'd,
    R: run::Worker<'d, ID>,
    X: lane::Plan<'d, Conn = Id<'d, ID>>,
{
    pub book: &'a mut run::Book<'b, R::Incoming<O>, O, WORK_LANES>,
    pub router: &'a mut works::Router<'r, R, R::Registry, R::Index>,
    pub turn: &'a mut run::Turn<'m, 'w, 'd, X>,
}

impl<'d, ID, R, O: credit::Origin, X, T> Dispatch<'d, X>
    for (&mut Session<'_, '_, '_, '_, '_, 'd, ID, R, O, X>, T)
where
    ID: Identity + 'd,
    R: run::Worker<'d, ID>,
    X: lane::Plan<'d, Conn = Id<'d, ID>, Evidence = event::Retirement>,
    T: Routes<'d, ID, R, X>,
{
    type Error = T::Error;
    type Open = T::Open;

    fn data<'work>(
        &mut self,
        key: Key,
        delivery: Delivery<'_, '_, 'work, 'd, X>,
    ) -> ControlFlow<(), Permit<'work, 'd>> {
        let (session, routes) = self;
        if let Some(row) = routes.stream(key) {
            let (native, data, end, permit) = delivery.take()?;
            row.data(native, data, end);
            return ControlFlow::Continue(permit);
        }
        let book = &mut *session.book;
        let row = book.requests.entry(key).map(Occupied::into_inner);
        if let Some(row) = &row
            && row.lane() == Some(Index::at::<BUILD_LANE>())
        {
            return ControlFlow::Break(());
        }
        let (native, data, end, permit) = delivery.take()?;
        if let Some(row) = row {
            let action = R::data(
                session.router,
                run::Input {
                    row,
                    ledger: &mut book.body_credit,
                    native,
                    turn: session.turn,
                },
                [data],
                end,
            );
            book.requests.account(action);
        } else {
            data.discard();
        }
        ControlFlow::Continue(permit)
    }

    fn head(
        self,
        native: &mut Connection<'d, X::Fields>,
        key: Key,
        head: Head<X::Fields>,
        end: Boundary,
        permit: Permit<'_, 'd>,
    ) -> Result<Self::Open, Self::Error> {
        let (session, routes) = self;
        routes.head(
            head,
            &mut run::Opening::new(session.book, native, session.turn, key, end),
            permit,
            session.router,
        )
    }

    fn trailers(
        &mut self,
        native: &mut Connection<'d, X::Fields>,
        key: Key,
        head: Head<X::Fields, ()>,
        end: Boundary,
    ) {
        let (session, routes) = self;
        if let Some(row) = routes.stream(key) {
            row.trailers(native, head, end);
        } else if matches!(end, Boundary::End)
            && let Some(row) = session.book.requests.entry(key)
        {
            let turn = &mut *session.turn;
            turn.mode
                .observe(life::Event::InputFinished(exchange::Id::new(
                    turn.owner, key,
                )));
            let action = R::data(
                session.router,
                run::Input {
                    row: row.into_inner(),
                    ledger: &mut session.book.body_credit,
                    native,
                    turn,
                },
                [],
                end,
            );
            session.book.requests.account(action);
        }
    }

    fn reset(
        &mut self,
        native: &mut Connection<'d, X::Fields>,
        key: Key,
        code: numbers::ErrorCode,
        retired: Option<event::Retirement>,
    ) {
        let (Session { book, router, turn }, routes) = self;
        let row = routes.stream(key);
        if row.is_none()
            && let Some(observer) = turn.mode.observer()
        {
            observer.cancel(key);
        }
        if let Some(write) = retired {
            write.release(turn.mode, turn.owner, cause::Staging::PeerRetired);
        }
        if let Some(row) = row {
            row.reset(native);
            return;
        }
        let call = exchange::Id::new(turn.owner, key);
        let mut active = if let Some(row) = book.requests.entry(key) {
            response::entry::<_, _, _, _, _, WORK_LANES, false, false>(
                row.into_inner(),
                &mut book.body_credit,
                native,
                turn.owner,
                key,
                turn.mode,
                code,
            );
            true
        } else {
            false
        };
        if let Some(task) = R::take_task(router.registry, router.index, key) {
            router.core.as_mut().cancel(task, call, turn.mode);
            active = true;
        }
        if active {
            call.retire(turn.mode, life::Outcome::Cancelled);
        }
    }

    fn retired(&mut self, write: event::Retirement) {
        write.release(
            self.0.turn.mode,
            self.0.turn.owner,
            cause::Staging::PeerRetired,
        );
    }

    fn session(&mut self) -> Option<(X::Conn, &mut X::Mode)> {
        Some((self.0.turn.owner, self.0.turn.mode))
    }
}

impl<'d, ID, R, X> Routes<'d, ID, R, X> for ()
where
    ID: Identity + 'd,
    R: run::Worker<'d, ID>,
    X: lane::Plan<'d, Conn = Id<'d, ID>, Fields = R::Plan, Evidence = event::Retirement>,
{
    type Error = conn::Error;
    type Open = ();
    type Stream<'a> = Infallible;
    fn stream(&mut self, _: Key) -> Option<Infallible> {
        None
    }

    fn head<O: credit::Origin>(
        self,
        head: Head<R::Plan>,
        opening: &mut run::Opening<'_, '_, '_, '_, 'd, R::Incoming<O>, O, X>,
        permit: Permit<'_, 'd>,
        router: &mut works::Router<'_, R, R::Registry, R::Index>,
    ) -> Result<(), conn::Error> {
        let key = opening.key();
        opening
            .turn
            .mode
            .observe(life::Event::ExchangeOpened(exchange::Id::new(
                opening.turn.owner,
                key,
            )));
        if let ControlFlow::Break(code) = R::begin(router, head, opening, permit)? {
            opening
                .book
                .rejected(opening.native, router, key, code, opening.turn);
        }
        Ok(())
    }
}
