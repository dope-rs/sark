use crate::{
    Key,
    conn::{self, event, machine::ready},
    frame::numbers,
    server::{
        Connection, Incoming, lane, response,
        task::{
            WORK_LANES, run,
            works::{self, BUILD_LANE},
        },
    },
};
use dope::{
    core::driver::{route::Identity, schedule::app::Permit},
    manifold::network::listener::conn::Id,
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
use std::{convert::Infallible, ops::ControlFlow};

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
    ) -> Result<ControlFlow<(), Self::Open>, Self::Error>
    where
        X::Evidence: event::Evidence<Retired: Copy>,
    {
        match ready.get() {
            event::Event::Data {
                stream_id: sid,
                boundary,
                ..
            } => {
                let (key, end) = (*sid, *boundary);
                if self.data(key, Delivery { ready, events, end }).is_break() {
                    return Ok(ControlFlow::Break(()));
                }
            }
            event::Event::Head {
                stream_id: sid,
                boundary,
                ..
            } => {
                let Some(permit) = events.permit() else {
                    return Ok(ControlFlow::Break(()));
                };
                let (key, end) = (*sid, *boundary);
                let Ok((head, native)) = ready.finish_head::<ready::RequestHead>() else {
                    unreachable!("head")
                };
                return self
                    .head(native, key, head, end, permit)
                    .map(ControlFlow::Continue);
            }
            _ if events.permit().is_none() => return Ok(ControlFlow::Break(())),
            event::Event::Trailers {
                stream_id: sid,
                boundary,
                ..
            } => {
                let (key, end) = (*sid, *boundary);
                let Ok((head, native)) = ready.finish_head::<ready::TrailersHead>() else {
                    unreachable!("trailers")
                };
                self.trailers(native, key, head, end);
            }
            event::Event::StreamReset {
                stream_id: sid,
                error,
                retired,
                validation: check,
            } => {
                if X::Mode::ENABLED
                    && let Some(cause) = check
                    && let Some((_, mode)) = self.session()
                {
                    mode.diagnostic(cause);
                }
                let (key, code, retired) = (*sid, *error, *retired);
                self.reset(ready.discard(), key, code, retired);
            }
            event::Event::EgressRetired { write } => {
                let write = *write;
                ready.discard();
                self.retired(write);
            }
            event::Event::PrefaceComplete => {
                ready.discard();
                if let Some((owner, mode)) = self.session() {
                    mode.observe(life::Event::SessionEstablished(owner));
                }
            }
            event::Event::GoAway { .. }
            | event::Event::PushPromise { .. }
            | event::Event::SettingsApplied
            | event::Event::SettingsAck
            | event::Event::Ping { .. } => {
                ready.discard();
            }
        }
        Ok(ControlFlow::Continue(Self::Open::default()))
    }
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

    fn receive(
        self,
        ready: Incoming<'_, 'd, X::Fields, event::Retirement>,
        events: &mut Events<'_, 'd>,
        book: &mut run::Requests<'d, R, WORK_LANES>,
        router: &mut works::Router<'_, R, R::Registry, R::Index>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
    ) -> Result<ControlFlow<(), Self::Open>, Self::Error> {
        Dispatch::receive(
            Mixed {
                routes: self,
                book,
                router,
                turn,
            },
            ready,
            events,
        )
    }
}

struct Mixed<'a, 'r, 'm, 'w, 'd, ID, R, X, T>
where
    ID: Identity + 'd,
    R: run::Worker<'d, ID>,
    X: lane::Plan<'d, Conn = Id<'d, ID>>,
{
    routes: T,
    book: &'a mut run::Requests<'d, R, WORK_LANES>,
    router: &'a mut works::Router<'r, R, R::Registry, R::Index>,
    turn: &'a mut run::Turn<'m, 'w, 'd, X>,
}

impl<'d, ID, R, X, T> Dispatch<'d, X> for Mixed<'_, '_, '_, '_, 'd, ID, R, X, T>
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
        if let Some(row) = self.routes.stream(key) {
            let (native, data, end, permit) = delivery.take()?;
            row.data(native, data, end);
            return ControlFlow::Continue(permit);
        }
        self.book.enter(|book| {
            let row = book.requests.entry(key).map(Occupied::into_inner);
            if let Some(row) = &row
                && row.lane() == Some(Index::at::<BUILD_LANE>())
            {
                return ControlFlow::Break(());
            }
            let (native, data, end, permit) = delivery.take()?;
            if let Some(row) = row {
                let action = self.router.dispatch::<ID, _, _, WORK_LANES, 0, true, 1, 1>(
                    row,
                    &mut book.body_credit,
                    native,
                    self.turn,
                    [([data], end)],
                );
                book.requests.account(action);
            } else {
                data.discard();
            }
            ControlFlow::Continue(permit)
        })
    }

    fn head(
        self,
        native: &mut Connection<'d, X::Fields>,
        key: Key,
        head: Head<X::Fields>,
        end: Boundary,
        permit: Permit<'_, 'd>,
    ) -> Result<Self::Open, Self::Error> {
        self.book.enter(|book| {
            self.routes.head(
                head,
                &mut run::Opening::new(book, native, self.turn, key, end),
                permit,
                self.router,
            )
        })
    }

    fn trailers(
        &mut self,
        native: &mut Connection<'d, X::Fields>,
        key: Key,
        head: Head<X::Fields, ()>,
        end: Boundary,
    ) {
        if let Some(row) = self.routes.stream(key) {
            row.trailers(native, head, end);
        } else if matches!(end, Boundary::End) {
            self.book.enter(|book| {
                let Some(row) = book.requests.entry(key) else {
                    return;
                };
                self.turn
                    .mode
                    .observe(life::Event::InputFinished(exchange::Id::new(
                        self.turn.owner,
                        key,
                    )));
                let action = self.router.dispatch::<ID, _, _, WORK_LANES, 0, true, 0, 1>(
                    row.into_inner(),
                    &mut book.body_credit,
                    native,
                    self.turn,
                    [([], end)],
                );
                book.requests.account(action);
            });
        }
    }

    fn reset(
        &mut self,
        native: &mut Connection<'d, X::Fields>,
        key: Key,
        code: numbers::ErrorCode,
        retired: Option<event::Retirement>,
    ) {
        let Self {
            routes,
            book,
            router,
            turn,
        } = self;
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
        let mut active = book.enter(|book| {
            let Some(row) = book.requests.entry(key) else {
                return false;
            };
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
        });
        if let Some(task) = R::take_task(router.registry, router.index, key) {
            router.core.as_mut().cancel(task, call, turn.mode);
            active = true;
        }
        if active {
            call.retire(turn.mode, life::Outcome::Cancelled);
        }
    }

    fn retired(&mut self, write: event::Retirement) {
        write.release(self.turn.mode, self.turn.owner, cause::Staging::PeerRetired);
    }

    fn session(&mut self) -> Option<(X::Conn, &mut X::Mode)> {
        Some((self.turn.owner, self.turn.mode))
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
