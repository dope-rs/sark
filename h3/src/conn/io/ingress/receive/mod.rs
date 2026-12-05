use dope_quic::{errors, wire::stream::Id};
use o3::buffer::storage::{self, Shared};
use o3::buffer::{hold, resident};
use sark_core::manifold::stream::Boundary;
use sark_http::field::metadata::{block, section::rules};

mod recv;

use ingress::schedule::Credit;
pub(in crate::conn) use recv::Recv;

use crate::{
    conn::{
        self, event,
        io::{
            Resume, ingress,
            ingress::stream::{self, table},
        },
    },
    link::Handoff,
};

trait Segment<'d>: AsRef<[u8]> {
    fn retain(self) -> Result<Shared<resident::State<'d>>, conn::Error>;
}

impl<'d> Segment<'d> for &[u8] {
    fn retain(self) -> Result<Shared<resident::State<'d>>, conn::Error> {
        let owner = Shared::try_copy(self).map_err(|error| conn::Error::Build(error.into()))?;
        Ok(Shared::from(owner))
    }
}

impl<'d> Segment<'d> for Vec<u8> {
    fn retain(mut self) -> Result<Shared<resident::State<'d>>, conn::Error> {
        let owner = Shared::try_from(&mut self)
            .map_err(|error| conn::Error::Build(storage::BuildError::Exhausted(error)))?;
        Ok(Shared::from(owner))
    }
}

impl<'d> Segment<'d> for Shared<resident::State<'d>> {
    fn retain(self) -> Result<Self, conn::Error> {
        Ok(self)
    }
}

fn is_blocked<P: rules::Policy, A: rules::Push, H: block::Initial>(
    state: &conn::Connection<'_, P, A, H>,
    id: Id,
) -> bool {
    state.qpack.blocked.contains(id) || state.streams.is_blocked(id)
}

fn rejected(budget: &mut conn::ByteBudget, bytes: usize, error: conn::Error) -> Handoff {
    Handoff::Rejected(match budget.release(bytes) {
        Ok(()) => error,
        Err(cause) => cause,
    })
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
}

impl<'d, P, A, H> Receive<'_, 'd, P, A, H>
where
    P: rules::Policy,
    A: rules::Push,
    H: block::Initial,
{
    fn input<S: Segment<'d>>(
        self,
        id: Id,
        token: Option<event::Token>,
        source: Option<S>,
        credit: conn::CreditMode,
        boundary: Boundary,
    ) -> Handoff {
        let (mut parts, streams) = ingress::Parts::split(self.conn);
        let len = match &source {
            Some(source) => {
                let len = source.as_ref().len();
                if let Err(error) = parts.ingress.budget.try_reserve(len) {
                    return Handoff::Rejected(error);
                }
                len
            }
            None => 0,
        };
        let entry = if parts.qpack.blocked.contains(id) {
            Ok(None)
        } else {
            streams.receive(parts.ingress.segments.get(), id, token)
        };
        let input = match entry {
            Ok(Some(input)) => input,
            Ok(None) => {
                let error = match (source.is_none(), credit) {
                    (true, _) => conn::Error::FinishBlocked {
                        stream_id: id.get(),
                    },
                    (false, conn::CreditMode::Held) => conn::Error::HandoffBlocked {
                        stream_id: id.get(),
                    },
                    (false, conn::CreditMode::Open) => conn::Error::AppendBlocked {
                        stream_id: id.get(),
                    },
                };
                return rejected(&mut parts.ingress.budget, len, error);
            }
            Err(error) => return rejected(&mut parts.ingress.budget, len, error),
        };
        if let Some(source) = source {
            if let Err(error) = input.recv.append(source, len, boundary, credit) {
                return rejected(&mut parts.ingress.budget, len, error);
            }
        } else {
            input.recv.merge(Boundary::End);
        }
        let state = match input.request {
            Some(state) => {
                let read = stream::request(&mut parts, id, input.recv, state);
                stream::complete(&mut parts, streams, id, Resume::Idle, read)
            }
            None => stream::unidirectional(&mut parts, streams, id, Resume::Idle),
        };
        Handoff::Accepted(state)
    }

    pub fn borrowed(self, id: Id, bytes: &[u8], boundary: Boundary) -> Result<(), conn::Error> {
        self.input(
            id,
            Some(id.into()),
            Some(bytes),
            conn::CreditMode::Open,
            boundary,
        )
        .into_result()
    }

    pub fn owned(self, id: Id, bytes: Vec<u8>, boundary: Boundary) -> Result<(), conn::Error> {
        self.input(
            id,
            Some(id.into()),
            Some(bytes),
            conn::CreditMode::Open,
            boundary,
        )
        .into_result()
    }

    pub fn shared(
        self,
        id: Id,
        bytes: Shared<resident::State<'d>>,
        boundary: Boundary,
    ) -> Result<(), conn::Error> {
        self.input(
            id,
            Some(id.into()),
            Some(bytes),
            conn::CreditMode::Open,
            boundary,
        )
        .into_result()
    }

    pub fn hold(self, id: Id, bytes: Shared<resident::State<'d>>, boundary: Boundary) -> Handoff {
        self.hold_with(id, Some(id.into()), bytes, boundary)
    }

    pub(crate) fn hold_with(
        self,
        id: Id,
        token: Option<event::Token>,
        bytes: Shared<resident::State<'d>>,
        boundary: Boundary,
    ) -> Handoff {
        self.input(id, token, Some(bytes), conn::CreditMode::Held, boundary)
    }

    pub(crate) fn finish(self, id: Id, token: Option<event::Token>) -> Result<(), conn::Error> {
        self.input::<&[u8]>(id, token, None, conn::CreditMode::Open, Boundary::End)
            .into_result()
    }

    pub fn is_blocked(self, id: Id) -> bool {
        is_blocked(self.conn, id)
    }

    pub(crate) fn defer(self, id: Id) -> Result<(), conn::Error> {
        let conn = self.conn;
        if is_blocked(conn, id) {
            return Err(conn::Error::DeferBlocked {
                stream_id: id.get(),
            });
        }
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
            let (queued, prior) =
                conn::Discard::new(&mut conn.ingress.events).try_input(token, origin)?;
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
