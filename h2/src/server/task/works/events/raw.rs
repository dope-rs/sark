use crate::{
    conn::{self, event, machine::ready},
    server::{
        self,
        app::Response,
        task::{self, Connection, timers::Transitions, works::events::Stream},
    },
    stream::Key,
};
use dope::{
    core::driver::{route::Identity, schedule::app::Permit},
    manifold::network::listener::conn::Id,
};
use o3::buffer::{resident, storage::Shared};
use sark_core::{
    life::{self, exchange},
    manifold::{server::drain::Events, stream::Boundary},
};
use sark_http::{
    field::metadata::section::{rules, state::decode::Head},
    owner::cause,
};
use std::{
    convert::Infallible,
    ops::ControlFlow,
    pin::Pin,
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
        key: Key,
        boundary: Boundary,
        permit: Permit<'_, 'd>,
        native: &mut Connection<'d, Self::Fields>,
        core: Pin<&mut R>,
        book: &mut task::raw::Requests<R::Incoming, 9>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        limits: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, Id<'d, ID>, M, P>,
    ) -> Result<Self::Open, Self::Error>;

    /// # Safety
    /// The HTTP book, route storage and event are owned by this connection.
    unsafe fn receive(
        mut self,
        mut ready: ready::raw::Incoming<
            '_,
            'd,
            crate::ServerRole,
            Self::Fields,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            event::Retirement,
        >,
        events: &mut Events<'_, 'd>,
        book: &mut task::raw::Requests<R::Incoming, 9>,
        core: Pin<&mut R>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        limits: &server::Config,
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
                if let Some(row) = self.stream(key) {
                    if events.permit().is_none() {
                        return Ok(ControlFlow::Break(()));
                    }
                    let data = unsafe { data.as_ptr().read() };
                    let native = unsafe {
                        ready.finish::<false>((boundary == Boundary::End).then_some(key))
                    };
                    row.data(native, data, boundary);
                } else if unsafe {
                    book.data_ready(
                        ready, key, data, boundary, events, core, registry, index, limits, turn,
                    )
                }
                .is_break()
                {
                    return Ok(ControlFlow::Break(()));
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
                        head, key, boundary, permit, native, core, book, registry, index, limits,
                        turn,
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
                    book.trailers(native, key, boundary, core, registry, index, limits, turn);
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
                let native = unsafe { ready.finish::<true>(Some(key)) };
                if let Some(row) = self.stream(key) {
                    if let Some(write) = retired {
                        write.release(turn.mode, turn.owner, cause::Staging::PeerRetired);
                    }
                    row.reset(native);
                } else {
                    book.peer_reset(
                        native, key, code, retired, core, registry, index, turn.owner, turn.mode,
                    );
                }
            }
            event::Event::EgressRetired { write } => {
                let write = *write;
                unsafe { ready.finish::<false>(None) };
                write.release(turn.mode, turn.owner, cause::Staging::PeerRetired);
            }
            event::Event::PrefaceComplete => {
                unsafe { ready.finish::<false>(None) };
                turn.mode
                    .observe(life::Event::SessionEstablished(turn.owner));
            }
            event::Event::GoAway { debug, .. } => unsafe {
                ptr::drop_in_place(debug);
                ready.finish::<false>(None);
            },
            event::Event::PushPromise { head, .. } => unsafe {
                ptr::drop_in_place(head);
                ready.finish::<false>(None);
            },
            event::Event::SettingsApplied
            | event::Event::SettingsAck
            | event::Event::Ping { .. } => {
                unsafe { ready.finish::<false>(None) };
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
        key: Key,
        boundary: Boundary,
        permit: Permit<'_, 'd>,
        native: &mut Connection<'d, R::Plan>,
        mut core: Pin<&mut R>,
        book: &mut task::raw::Requests<R::Incoming, 9>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        limits: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, Id<'d, ID>, M, P>,
    ) -> Result<(), conn::Error> {
        turn.mode
            .observe(life::Event::ExchangeOpened(exchange::Id::new(
                turn.owner, key,
            )));
        if let ControlFlow::Break(code) = core.as_mut().begin(
            head, book, native, key, boundary, permit, registry, index, limits, turn,
        )? {
            book.rejected(
                native, core, registry, index, turn.owner, key, code, turn.mode,
            );
        }
        Ok(())
    }
}
