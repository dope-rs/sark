use o3::buffer::storage::Shared;
use dope_quic::{errors, wire::stream::Id};
use o3::buffer::{hold, resident};
use sark_core::manifold::stream::Boundary;
use sark_http::field::metadata::section::rules;

mod buf;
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

fn is_blocked<P: rules::Policy, A: rules::Push, H: sark_http::field::metadata::block::Initial>(
    state: &conn::Connection<'_, P, A, H>,
    id: Id,
) -> bool {
    state.qpack.blocked.contains(id) || state.streams.is_blocked(id)
}

/// Exclusive capability for applying one H3 input transaction.
#[repr(transparent)]
pub struct Receive<
    'a,
    'd,
    P: rules::Policy = rules::RetainRaw,
    A: rules::Push = rules::RejectPush,
    H: sark_http::field::metadata::block::Initial = sark_http::field::metadata::block::Response,
> {
    conn: &'a mut conn::Connection<'d, P, A, H>,
}

impl<'a, 'd, P: rules::Policy, A: rules::Push, H: sark_http::field::metadata::block::Initial>
    Receive<'a, 'd, P, A, H>
{
    pub const fn new(conn: &'a mut conn::Connection<'d, P, A, H>) -> Self {
        Self { conn }
    }
}

impl<'d, P, A, H> Receive<'_, 'd, P, A, H>
where
    P: rules::Policy,
    A: rules::Push,
    H: sark_http::field::metadata::block::Initial,
{
    fn prepare(
        &mut self,
        id: Id,
        token: Option<event::Token>,
        bytes: usize,
        credit: conn::CreditMode,
    ) -> Result<&mut Recv<'d>, conn::Error> {
        let conn = &mut *self.conn;
        conn.ingress.budget.try_reserve(bytes)?;
        if is_blocked(conn, id) {
            let error = match credit {
                conn::CreditMode::Open => conn::Error::AppendBlocked {
                    stream_id: id.get(),
                },
                conn::CreditMode::Held => conn::Error::HandoffBlocked {
                    stream_id: id.get(),
                },
            };
            conn.ingress.budget.release(bytes)?;
            return Err(error);
        }
        match conn.streams.receive(conn.ingress.segments.get(), id, token) {
            Ok(recv) => Ok(recv),
            Err(error) => {
                conn.ingress.budget.release(bytes)?;
                Err(error)
            }
        }
    }

    fn commit(self, id: Id, bytes: usize, appended: Result<(), conn::Error>) -> Handoff {
        match appended {
            Ok(()) => Handoff::Accepted(stream::drive(self.conn, id, Resume::Idle)),
            Err(error) => Handoff::Rejected(match self.conn.release_rx(bytes) {
                Ok(()) => error,
                Err(error) => error,
            }),
        }
    }

    pub fn borrowed(mut self, id: Id, bytes: &[u8], boundary: Boundary) -> Result<(), conn::Error> {
        let len = bytes.len();
        let recv = self.prepare(id, Some(id.into()), len, conn::CreditMode::Open)?;
        let appended = recv.append(bytes, boundary);
        self.commit(id, len, appended).into_result()
    }

    pub fn owned(mut self, id: Id, bytes: Vec<u8>, boundary: Boundary) -> Result<(), conn::Error> {
        let len = bytes.len();
        let recv = self.prepare(id, Some(id.into()), len, conn::CreditMode::Open)?;
        let appended = recv.append_owned(bytes, boundary);
        self.commit(id, len, appended).into_result()
    }

    pub fn shared(
        mut self,
        id: Id,
        bytes: Shared<resident::State<'d>>,
        boundary: Boundary,
    ) -> Result<(), conn::Error> {
        let len = bytes.len();
        let recv = self.prepare(id, Some(id.into()), len, conn::CreditMode::Open)?;
        let appended = recv.append_pool(bytes, boundary);
        self.commit(id, len, appended).into_result()
    }

    pub fn hold(self, id: Id, bytes: Shared<resident::State<'d>>, boundary: Boundary) -> Handoff {
        self.hold_with(id, Some(id.into()), bytes, boundary)
    }

    pub(crate) fn hold_with(
        mut self,
        id: Id,
        token: Option<event::Token>,
        bytes: Shared<resident::State<'d>>,
        boundary: Boundary,
    ) -> Handoff {
        let len = bytes.len();
        let recv = match self.prepare(id, token, len, conn::CreditMode::Held) {
            Ok(prepared) => prepared,
            Err(error) => return Handoff::Rejected(error),
        };
        let appended = recv.append_held(bytes, boundary);
        self.commit(id, len, appended)
    }

    pub(crate) fn finish(self, id: Id, token: Option<event::Token>) -> Result<(), conn::Error> {
        let conn = self.conn;
        if is_blocked(conn, id) {
            return Err(conn::Error::FinishBlocked {
                stream_id: id.get(),
            });
        }
        let recv = conn
            .streams
            .receive(conn.ingress.segments.get(), id, token)?;
        recv.merge(Boundary::End);
        stream::drive(conn, id, Resume::Idle)?;
        Ok(())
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
            conn::io::ingress::try_event(&mut conn.ingress.events)?.push_back(
                event::Event::Reset {
                    stream_id: token,
                    error_code: code,
                    origin,
                    released,
                },
            );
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
        conn::io::ingress::try_event(&mut conn.ingress.events)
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
