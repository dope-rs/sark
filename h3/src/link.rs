//! Typed transport ownership boundary.

use o3::buffer::storage::Shared;
use std::num::NonZero;

use dope_quic::wire::stream::Id;
use o3::buffer::resident;
use sark_core::manifold::stream::Boundary;
use sark_http::{self, field::metadata::section::rules};

use crate::conn::{self, event, io};

const RECEIVE_QUANTUM: usize = 32;
const CREDIT_QUANTUM: usize = 32;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Flush {
    Drained,
    Pending,
    Blocked,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Open,
    Suspended,
}

/// Ownership result of one retained receive handoff.
#[must_use]
#[derive(PartialEq, Eq)]
pub enum Handoff {
    Rejected(conn::Error),
    Accepted(Result<Status, conn::Error>),
}

impl Handoff {
    pub(crate) fn into_result(self) -> Result<(), conn::Error> {
        match self {
            Self::Rejected(error) | Self::Accepted(Err(error)) => Err(error),
            Self::Accepted(Ok(_)) => Ok(()),
        }
    }
}

/// One atomic receive-side transport handoff.
#[must_use]
pub enum Receive<'d, C> {
    Pending,
    Segment {
        bytes: Shared<resident::State<'d>>,
        boundary: Boundary,
        credit: C,
    },
    Finished,
}

pub trait Recv<'d> {
    type Credit;
    type Error: From<conn::Error>;

    /// Transfers one exact owner with its FIN fact.
    fn recv_stream(&mut self, id: Id) -> Result<Receive<'d, Self::Credit>, Self::Error>;

    /// Commits one successful owner handoff.
    fn accept(&mut self, credit: Self::Credit) -> Result<(), Self::Error>;

    /// Rolls back one failed owner handoff.
    fn reject(&mut self, credit: Self::Credit);

    /// Releases one non-empty byte credit; scheduling resumes bypass ownership.
    fn release(&mut self, id: Id, bytes: NonZero<usize>) -> Result<(), Self::Error>;
}

/// Exclusive receive pump over one transport and its H3 connection.
#[repr(C)]
pub struct Pump<
    'a,
    'd,
    R: Recv<'d>,
    P: rules::Policy = rules::RetainRaw,
    A: rules::Push = rules::RejectPush,
    H: sark_http::field::metadata::block::Initial = sark_http::field::metadata::block::Response,
> {
    recv: &'a mut R,
    conn: &'a mut conn::Connection<'d, P, A, H>,
}

impl<'a, 'd, R, P, A, H> Pump<'a, 'd, R, P, A, H>
where
    R: Recv<'d>,
    P: rules::Policy,
    A: rules::Push,
    H: sark_http::field::metadata::block::Initial,
{
    pub const fn new(recv: &'a mut R, conn: &'a mut conn::Connection<'d, P, A, H>) -> Self {
        Self { recv, conn }
    }

    pub fn event(mut self, id: Id) -> Result<(), R::Error> {
        let token = event::Token::from(id);
        self.pump(id, Some(token))
    }

    pub fn token(mut self, id: Id, token: u64) -> Result<(), R::Error> {
        let token = event::Token::new(token).ok_or(conn::Error::Identity { raw: token })?;
        self.pump(id, Some(token))
    }

    pub fn credit(&mut self) -> Result<(), R::Error> {
        for _ in 0..CREDIT_QUANTUM {
            let Some((id, bytes, resume)) = self.conn.events().poll_credit()? else {
                return Ok(());
            };
            if let Some(bytes) = NonZero::<usize>::new(bytes) {
                self.recv.release(id, bytes)?;
            }
            if matches!(resume, io::Resume::Ready) {
                self.pump(id, None)?;
            }
        }
        Ok(())
    }

    fn pump(&mut self, id: Id, token: Option<event::Token>) -> Result<(), R::Error> {
        if io::Receive::new(self.conn).is_blocked(id) {
            return Ok(());
        }
        for _ in 0..RECEIVE_QUANTUM {
            let (bytes, boundary, credit) = match self.recv.recv_stream(id)? {
                Receive::Pending => return Ok(()),
                Receive::Finished => {
                    io::Receive::new(self.conn).finish(id, token)?;
                    if token.is_some() {
                        self.credit()?;
                    }
                    return Ok(());
                }
                Receive::Segment {
                    bytes,
                    boundary,
                    credit,
                } => (bytes, boundary, credit),
            };
            let state = match io::Receive::new(self.conn).hold_with(id, token, bytes, boundary) {
                Handoff::Rejected(error) => {
                    self.recv.reject(credit);
                    return Err(error.into());
                }
                Handoff::Accepted(state) => {
                    self.recv.accept(credit)?;
                    state?
                }
            };
            if token.is_some() {
                self.credit()?;
            }
            if state == Status::Suspended {
                return Ok(());
            }
            if matches!(boundary, Boundary::End) {
                return Ok(());
            }
        }
        Ok(io::Receive::new(self.conn).defer(id)?)
    }
}
