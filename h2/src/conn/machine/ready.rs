use crate::block::{Initial, Plan};
use o3::{
    buffer::{resident, storage},
    mem::slot,
};
use sark_core::http::field::metadata::section::{rules, state::decode};
use sark_core::life::session;

use crate::conn::{
    event, machine,
    registry::record::{Claim, Terminal},
};

pub trait EventHead<'d, R, F, E>
where
    R: Initial,
    F: rules::Policy,
    E: event::Evidence,
{
    type Head;

    #[doc(hidden)]
    fn take(event: event::Event<'d, R, F, E>) -> Option<Self::Head>;
}

pub struct RequestHead;

pub struct TrailersHead;

impl<'d, R, F, E> EventHead<'d, R, F, E> for RequestHead
where
    R: Initial,
    F: rules::Policy,
    E: event::Evidence,
{
    type Head = decode::Head<F, R>;

    fn take(event: event::Event<'d, R, F, E>) -> Option<Self::Head> {
        match event {
            event::Event::Head { head, .. } => Some(head),
            _ => None,
        }
    }
}

impl<'d, R, F, E> EventHead<'d, R, F, E> for TrailersHead
where
    R: Initial,
    F: rules::Policy,
    E: event::Evidence,
{
    type Head = decode::Head<F, ()>;

    fn take(event: event::Event<'d, R, F, E>) -> Option<Self::Head> {
        match event {
            event::Event::Trailers { head, .. } => Some(head),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Mismatch;

type Resumed<'a, 'd, H, R, F, C, A, E, P> = (H, &'a mut machine::Connection<'d, R, F, C, A, E, P>);

type Finished<'a, 'd, H, R, F, C, A, E, P> = Result<Resumed<'a, 'd, H, R, F, C, A, E, P>, Mismatch>;

type Loan<'a, 'd, R, F, C, A, E, P> =
    slot::Loan<'a, machine::Connection<'d, R, F, C, A, E, P>, event::Event<'d, R, F, E>>;

type Selection<'a, 'd, R, F, C, A, E, P> =
    Result<Loan<'a, 'd, R, F, C, A, E, P>, &'a mut machine::Connection<'d, R, F, C, A, E, P>>;

/// An admitted resident event with exclusive access to its connection.
#[must_use]
pub struct Incoming<'a, 'd, R, F, C, A, E, P = resident::Any>
where
    R: Initial,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub(super) event: Loan<'a, 'd, R, F, C, A, E, P>,
}

impl<'d, 'a, R, F, C, A, E, P> Incoming<'a, 'd, R, F, C, A, E, P>
where
    R: Initial,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub(super) fn loan(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E, P>,
    ) -> Selection<'a, 'd, R, F, C, A, E, P> {
        slot::Loan::select(conn, |root| &mut root.ingress.event)
    }

    pub(crate) fn new(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E, P>,
    ) -> Result<Self, &'a mut machine::Connection<'d, R, F, C, A, E, P>> {
        Ok(Self {
            event: Self::loan(conn)?,
        })
    }

    pub fn take(self) -> event::Event<'d, R, F, E> {
        self.consume().0
    }

    pub fn get(&self) -> &event::Event<'d, R, F, E> {
        self.event.get()
    }

    fn claim(&self) -> Option<Claim<Terminal>> {
        use sark_core::manifold::stream::Boundary;
        if matches!(crate::Endpoint::of::<R>(), crate::Endpoint::Server) {
            match self.event.get() {
                event::Event::Head {
                    stream_id: key,
                    boundary: Boundary::End,
                    ..
                }
                | event::Event::Trailers {
                    stream_id: key,
                    boundary: Boundary::End,
                    ..
                }
                | event::Event::Data {
                    stream_id: key,
                    boundary: Boundary::End,
                    ..
                }
                | event::Event::StreamReset { stream_id: key, .. } => Some(Claim::terminal(*key)),
                _ => None,
            }
        } else {
            None
        }
    }

    pub fn data_mut(&mut self) -> Option<&mut event::DataPayload<'d>> {
        match self.event.get_mut() {
            event::Event::Data { data, .. } => Some(data),
            _ => None,
        }
    }

    pub fn discard(self) -> &'a mut machine::Connection<'d, R, F, C, A, E, P> {
        let claim = self.claim();
        Self::resume(self.event.clear(), claim)
    }

    pub(crate) fn consume(self) -> Resumed<'a, 'd, event::Event<'d, R, F, E>, R, F, C, A, E, P> {
        let claim = self.claim();
        let (event, conn) = self.event.take();
        (event, Self::resume(conn, claim))
    }

    pub fn finish_head<H>(self) -> Finished<'a, 'd, H::Head, R, F, C, A, E, P>
    where
        H: EventHead<'d, R, F, E>,
    {
        let (event, conn) = self.consume();
        Ok((H::take(event).ok_or(Mismatch)?, conn))
    }

    pub fn finish_data(self) -> Finished<'a, 'd, event::DataPayload<'d>, R, F, C, A, E, P> {
        let (event, conn) = self.consume();
        match event {
            event::Event::Data { data, .. } | event::Event::GoAway { debug: data, .. } => {
                Ok((data, conn))
            }
            _ => Err(Mismatch),
        }
    }

    fn resume(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E, P>,
        claim: Option<Claim<Terminal>>,
    ) -> &'a mut machine::Connection<'d, R, F, C, A, E, P> {
        if let Some(claim) = claim {
            claim.settle(&mut conn.protocol.state.active_streams.store);
        }
        conn
    }
}

const _: () = assert!(
    core::mem::size_of::<
        Incoming<
            'static,
            'static,
            Plan,
            rules::RetainRaw,
            storage::Shared,
            rules::RejectPush,
            event::Retirement,
        >,
    >() == 2 * core::mem::size_of::<usize>()
);
