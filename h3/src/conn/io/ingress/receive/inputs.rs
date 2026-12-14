use dope_quic::{errors, wire::stream::Id};
use o3::buffer::storage::{BuildError, Shared};
use o3::buffer::{hold, resident};
use sark_core::http::field::metadata::{
    block,
    section::{rules, state::decode::Head},
};
use sark_core::manifold::stream::Boundary;

use ingress::{receive::Extent, schedule::Credit};

use crate::{
    conn::{
        self,
        event::{self, Event},
        io::{
            Resume, ingress,
            ingress::stream::{self, table},
        },
    },
    link::Handoff,
};

pub trait Segment<'d>: AsRef<[u8]> + Sized {
    fn into_segment(self) -> impl Segment<'d> {
        self
    }

    fn retain(self) -> Result<Shared<resident::State<'d>>, conn::Error> {
        let owner =
            Shared::try_copy(self.as_ref()).map_err(|error| conn::Error::Build(error.into()))?;
        Ok(Shared::from(owner))
    }
}

impl<'d, T: AsRef<[u8]> + ?Sized> Segment<'d> for &T {
    fn into_segment(self) -> impl Segment<'d> {
        T::as_ref(self)
    }
}

impl<'d, T: AsRef<[u8]> + ?Sized> Segment<'d> for &mut T {
    fn into_segment(self) -> impl Segment<'d> {
        T::as_ref(self)
    }
}

impl<'d> Segment<'d> for Vec<u8> {
    fn retain(mut self) -> Result<Shared<resident::State<'d>>, conn::Error> {
        let owner = Shared::try_from(&mut self)
            .map_err(|error| conn::Error::Build(BuildError::Storage(error.into())))?;
        Ok(Shared::from(owner))
    }
}

impl<'d> Segment<'d> for Shared<resident::State<'d>> {
    fn retain(self) -> Result<Self, conn::Error> {
        Ok(self)
    }
}

/// Exclusive capability for applying one H3 input transaction.
#[repr(transparent)]
pub struct Receive<
    'a,
    'd,
    P: rules::Policy = rules::RetainRaw,
    A: rules::Push = rules::RejectPush,
    H: block::Initial = block::Response,
> {
    conn: &'a mut conn::Connection<'d, P, A, H>,
}

impl<'a, 'd, P: rules::Policy, A: rules::Push, H: block::Initial> Receive<'a, 'd, P, A, H> {
    pub const fn new(conn: &'a mut conn::Connection<'d, P, A, H>) -> Self {
        Self { conn }
    }

    pub(crate) fn select(self, id: Id) -> Selected<'a, 'd, P, A, H> {
        let (parts, streams) = ingress::Parts::split(self.conn);
        let input = if parts.qpack.blocked.contains(id) {
            Ok(None)
        } else {
            streams.receive(id)
        };
        Selected { parts, input, id }
    }
}

pub(crate) struct Selected<'a, 'd, P: rules::Policy, A: rules::Push, H: block::Initial> {
    parts: ingress::Parts<'a, 'd, P, A, H>,
    input: Result<Option<table::Input<'a, 'd>>, conn::Error>,
    id: Id,
}

impl<'d, P, A, H> Selected<'_, 'd, P, A, H>
where
    P: rules::Policy,
    A: rules::Push,
    H: block::Initial,
{
    pub(crate) fn blockage(&self) -> Option<bool> {
        match &self.input {
            Ok(None) => Some(true),
            Ok(Some(input)) if input.is_live() => Some(false),
            _ => None,
        }
    }

    pub(crate) fn feed<S: Segment<'d>>(
        self,
        token: Option<event::Token>,
        source: Option<S>,
        credit: conn::CreditMode,
        boundary: Boundary,
        head: Option<&mut Option<Head<P, H>>>,
    ) -> Result<stream::Action, conn::Error> {
        let Self {
            mut parts,
            input,
            id,
        } = self;
        let len = source.as_ref().map_or(0, |bytes| bytes.as_ref().len());
        if source.is_some() {
            parts.ingress.budget.try_reserve(len)?;
        }
        let result = match input {
            Ok(Some(input)) => {
                let extent = Extent {
                    source,
                    len,
                    boundary,
                    credit,
                };
                stream::feed(&mut parts, input, id, token, extent, head)
            }
            Ok(None) => Err(match (source.is_none(), credit) {
                (true, _) => conn::Error::FinishBlocked {
                    stream_id: id.get(),
                },
                (false, conn::CreditMode::Held) => conn::Error::HandoffBlocked {
                    stream_id: id.get(),
                },
                (false, conn::CreditMode::Open) => conn::Error::AppendBlocked {
                    stream_id: id.get(),
                },
            }),
            Err(error) => Err(error),
        };
        if result.is_err() {
            parts.ingress.budget.release(len)?;
        }
        result
    }
}

impl<'d, P: rules::Policy, A: rules::Push, H: block::Initial> Receive<'_, 'd, P, A, H> {
    /// Retains accepted bytes by copying a slice or adopting a vector or resident buffer.
    pub fn append(
        self,
        id: Id,
        bytes: impl Segment<'d>,
        boundary: Boundary,
    ) -> Result<(), conn::Error> {
        let action = Receive::new(self.conn).select(id).feed(
            Some(id.into()),
            Some(bytes.into_segment()),
            conn::CreditMode::Open,
            boundary,
            None,
        )?;
        action.finish(self.conn, id, Resume::Idle).map(drop)
    }

    pub fn hold(self, id: Id, bytes: Shared<resident::State<'d>>, boundary: Boundary) -> Handoff {
        match Receive::new(self.conn).select(id).feed(
            Some(id.into()),
            Some(bytes),
            conn::CreditMode::Held,
            boundary,
            None,
        ) {
            Ok(action) => Handoff::Accepted(action.finish(self.conn, id, Resume::Idle)),
            Err(error) => Handoff::Rejected(error),
        }
    }

    pub fn is_blocked(self, id: Id) -> bool {
        self.conn.qpack.blocked.contains(id) || self.conn.streams.blockage(id) == Some(true)
    }

    pub(crate) fn defer(self, id: Id) -> Result<(), conn::Error> {
        if Receive::new(self.conn).is_blocked(id) {
            return Err(conn::Error::DeferBlocked {
                stream_id: id.get(),
            });
        }
        let conn = self.conn;
        let recv = conn
            .streams
            .recv_mut(id)
            .ok_or(conn::Error::StreamMissing {
                stream_id: id.get(),
            })?;
        conn.ingress
            .waiters
            .push_ready(id, recv)
            .map_err(conn::Error::Wait)?;
        Ok(())
    }

    pub fn reset(
        self,
        id: Id,
        supplied: Option<event::Token>,
        code: errors::Code,
    ) -> Result<hold::Charge, (conn::Error, hold::Charge)> {
        let conn = self.conn;
        (|| {
            table::direction(id)?;
            if conn.session.is_critical(id) || conn.streams.is_critical(id) {
                return Err(conn::Error::ClosedCriticalStream(id.get()));
            }
            if let (Some(expected), Some(actual)) = (conn.streams.token(id), supplied)
                && actual != expected
            {
                return Err(conn::Error::TokenMismatch {
                    expected: expected.raw(),
                    actual: actual.raw(),
                });
            }
            if conn.ingress.events.is_full() {
                return Err(conn::Error::EventCapacity {
                    len: conn.ingress.events.len(),
                    capacity: conn.ingress.events.capacity(),
                });
            }
            let (stored, mut released) = Credit::new(conn).discard(id)?.into_parts();
            let (token, origin) = match stored.or(supplied) {
                Some(token) => (token, event::Origin::Transport),
                None => (id.into(), event::Origin::Wire),
            };
            let (queued, prior) = Event::select::<true>(&mut conn.ingress.events, token, origin)?;
            conn.ingress.budget.release(queued)?;
            released = conn::try_add_credit(released, prior)?;
            if conn.ingress.data_credit == conn::CreditMode::Held {
                released = conn::try_add_credit(released, queued)?;
            }
            ingress::try_event(&mut conn.ingress.events)?.push_back(event::Event::Reset {
                stream_id: token,
                error_code: code,
                origin,
                released,
            });
            Ok(())
        })()
        .map_err(|error| (error, hold::Charge::default()))?;
        conn.queues.discard(id)
    }

    pub fn stop(
        self,
        id: Id,
        supplied: Option<event::Token>,
        code: errors::Code,
    ) -> Result<hold::Charge, (conn::Error, hold::Charge)> {
        table::direction(id).map_err(|error| (error, hold::Charge::default()))?;
        let conn = self.conn;
        if conn.session.is_critical(id) || conn.streams.is_critical(id) {
            return Err((
                conn::Error::ClosedCriticalStream(id.get()),
                hold::Charge::default(),
            ));
        }
        if let (Some(expected), Some(actual)) = (conn.streams.token(id), supplied)
            && actual != expected
        {
            return Err((
                conn::Error::TokenMismatch {
                    expected: expected.raw(),
                    actual: actual.raw(),
                },
                hold::Charge::default(),
            ));
        }
        let (token, origin) = match supplied {
            Some(token) => (token, event::Origin::Transport),
            None => (id.into(), event::Origin::Wire),
        };
        ingress::try_event(&mut conn.ingress.events)
            .map_err(|error| (error, hold::Charge::default()))?
            .push_front(event::Event::Stopped {
                stream_id: token,
                error_code: code,
                origin,
            });
        conn.queues.discard(id)
    }
}

const _: () =
    assert!(core::mem::size_of::<Receive<'static, 'static>>() == core::mem::size_of::<usize>());
