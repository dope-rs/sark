use crate::block::Plan;
use crate::{
    conn::{self, event, machine::ready},
    server::{
        app::Response,
        response,
        task::{
            self,
            timers::Transitions,
            works::{self, events::Stream},
        },
    },
    stream::Key,
};
use dope::{
    core::driver::{route::Identity, schedule::app::Permit},
    manifold::network::listener::conn::Id,
};
use o3::{
    buffer::{resident, storage::Shared},
    depot::array::Index,
};
use sark_core::{
    life::{self, exchange},
    manifold::{schedule::Occupied, server::drain::Events, stream::Boundary},
};
use sark_http::{
    field::metadata::section::{rules, state::decode::Head},
    owner::cause,
};
use std::{
    convert::Infallible,
    ops::ControlFlow,
    ptr::{self, NonNull},
};

pub trait Routes<'d, ID, R, M, P>: Sized
where
    ID: Identity + 'd,
    R: task::raw::Worker<'d, ID>,
{
    type Fields: rules::Policy;
    type Error: From<conn::Error>;
    type Open: Default;
    type Stream<'a>: Stream<'d, Self::Fields>
    where
        Self: 'a;

    fn stream(&mut self, key: Key) -> Option<Self::Stream<'_>>;

    fn head(
        self,
        head: Head<Self::Fields>,
        opening: &mut task::raw::Opening<
            '_,
            '_,
            '_,
            'd,
            R::Incoming,
            Self::Fields,
            event::Retirement,
            Id<'d, ID>,
            M,
            P,
        >,
        permit: Permit<'_, 'd>,
        router: &mut works::Router<'_, R, R::Registry, R::Index>,
    ) -> Result<Self::Open, Self::Error>;

    /// # Safety
    /// The HTTP book, route storage and event are owned by this connection.
    unsafe fn receive(
        mut self,
        mut ready: ready::raw::Incoming<
            '_,
            'd,
            Plan,
            Self::Fields,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            event::Retirement,
        >,
        events: &mut Events<'_, 'd>,
        book: &mut task::raw::Requests<R::Incoming, 9>,
        router: &mut works::Router<'_, R, R::Registry, R::Index>,
        turn: &mut task::raw::Turn<'_, '_, 'd, Id<'d, ID>, M, P>,
    ) -> Result<ControlFlow<(), Self::Open>, Self::Error>
    where
        M: life::Mode<Id<'d, ID>, Key, Observer: Transitions>,
        P: Response<exchange::Id<Id<'d, ID>, Key>>,
    {
        // SAFETY: for each variant, take each owned field once and end its loan before native reentry.
        match unsafe { ready.get_mut() } {
            event::Event::Data {
                stream_id: sid,
                data,
                boundary,
            } => {
                let (key, data, boundary) = (*sid, NonNull::from(data), *boundary);
                let route = match self.stream(key) {
                    Some(row) => ControlFlow::Break(row),
                    None => {
                        let row = book.requests.entry(key).map(Occupied::into_inner);
                        if row
                            .as_ref()
                            .is_some_and(|row| row.lane() == Some(Index::<9>::at::<7>()))
                        {
                            return Ok(ControlFlow::Break(()));
                        }
                        ControlFlow::Continue(row)
                    }
                };
                if events.permit().is_none() {
                    return Ok(ControlFlow::Break(()));
                }
                let data = unsafe { data.as_ptr().read() };
                let native =
                    unsafe { ready.finish::<false>((boundary == Boundary::End).then_some(key)) };
                match route {
                    ControlFlow::Break(row) => row.data(native, data, boundary),
                    ControlFlow::Continue(Some(row)) => {
                        let control = works::raw::dispatch::<_, _, _, _, 9, 0, true, 1, 1>(
                            router,
                            row,
                            &mut book.body_credit,
                            native,
                            turn,
                            [([data], boundary)],
                        );
                        book.requests.account(control);
                    }
                    ControlFlow::Continue(None) => data.discard(),
                }
            }
            event::Event::Head {
                stream_id: sid,
                head,
                boundary,
            } => {
                let Some(permit) = events.permit() else {
                    return Ok(ControlFlow::Break(()));
                };
                let (key, boundary, head) = (*sid, *boundary, unsafe { ptr::read(head) });
                let native =
                    unsafe { ready.finish::<false>((boundary == Boundary::End).then_some(key)) };
                return self
                    .head(
                        head,
                        &mut task::raw::Opening::new(book, native, turn, key, boundary),
                        permit,
                        router,
                    )
                    .map(ControlFlow::Continue);
            }
            _ if events.permit().is_none() => return Ok(ControlFlow::Break(())),
            event::Event::Trailers {
                stream_id: sid,
                head,
                boundary,
            } => {
                let (key, boundary, head) = (*sid, *boundary, unsafe { ptr::read(head) });
                let native =
                    unsafe { ready.finish::<false>((boundary == Boundary::End).then_some(key)) };
                if let Some(row) = self.stream(key) {
                    row.trailers(native, head, boundary);
                } else {
                    if matches!(boundary, Boundary::End)
                        && let Some(row) = book.requests.entry(key)
                    {
                        turn.mode
                            .observe(life::Event::InputFinished(exchange::Id::new(
                                turn.owner, key,
                            )));
                        let control = works::raw::dispatch::<_, _, _, _, 9, 0, true, 0, 1>(
                            router,
                            row.into_inner(),
                            &mut book.body_credit,
                            native,
                            turn,
                            [([], boundary)],
                        );
                        book.requests.account(control);
                    }
                    drop(head);
                }
            }
            event::Event::StreamReset {
                stream_id: sid,
                error,
                retired,
                validation: check,
            } => {
                if M::ENABLED
                    && let Some(cause) = check
                {
                    turn.mode.diagnostic(cause);
                }
                let (key, code, retired) = (*sid, *error, *retired);
                let native = ready.discard();
                let row = self.stream(key);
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
                } else {
                    let call = exchange::Id::new(turn.owner, key);
                    let mut active = false;
                    if let Some(row) = book.requests.entry(key) {
                        unsafe {
                            response::raw::entry::<_, _, _, _, 9, false, false>(
                                row.into_inner(),
                                &mut book.body_credit,
                                native,
                                turn.owner,
                                key,
                                turn.mode,
                                code,
                            );
                        }
                        active = true;
                    }
                    if let Some(task) = R::take_task(router.registry, router.index, key) {
                        router.core.as_mut().cancel(task, call, turn.mode);
                        active = true;
                    }
                    if active {
                        call.retire(turn.mode, life::Outcome::Cancelled);
                    }
                }
            }
            event::Event::EgressRetired { write } => {
                let write = *write;
                ready.discard();
                write.release(turn.mode, turn.owner, cause::Staging::PeerRetired);
            }
            event::Event::PrefaceComplete => {
                ready.discard();
                turn.mode
                    .observe(life::Event::SessionEstablished(turn.owner));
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

impl<'d, ID, R, M, P> Routes<'d, ID, R, M, P> for ()
where
    ID: Identity + 'd,
    R: task::raw::Worker<'d, ID>,
    M: life::Mode<Id<'d, ID>, Key, Observer: Transitions>,
    P: Response<exchange::Id<Id<'d, ID>, Key>>,
{
    type Fields = R::Plan;
    type Error = conn::Error;
    type Open = ();
    type Stream<'a> = Infallible;
    fn stream(&mut self, _: Key) -> Option<Infallible> {
        None
    }

    fn head(
        self,
        head: Head<R::Plan>,
        opening: &mut task::raw::Opening<
            '_,
            '_,
            '_,
            'd,
            R::Incoming,
            R::Plan,
            event::Retirement,
            Id<'d, ID>,
            M,
            P,
        >,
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
