//! Typed transport ownership boundary.

use o3::buffer::storage::Shared;
use std::num::NonZero;

use dope_quic::wire::stream::Id;
use o3::buffer::resident;
use sark_core::http::field::metadata::{block, section::rules};
use sark_core::manifold::stream::Boundary;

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
    fn status(self) -> Result<Status, conn::Error> {
        match self {
            Self::Rejected(error) => Err(error),
            Self::Accepted(state) => state,
        }
    }

    pub(crate) fn into_result(self) -> Result<(), conn::Error> {
        self.status().map(drop)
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
    Covered,
}

pub trait Accepted<'d, C, E> {
    fn recv(&mut self) -> Result<Receive<'d, C>, E>;
    fn merge(&mut self, credit: C) -> Result<(), E>;
    fn release(self, bytes: NonZero<usize>) -> Result<(), E>;
}

pub trait Recv<'d> {
    type Credit;
    type Error: From<conn::Error>;

    /// Transfers one exact owner with its FIN fact.
    fn recv_stream(&mut self, id: Id) -> Result<Receive<'d, Self::Credit>, Self::Error>;

    /// Commits one successful owner handoff.
    fn accept(
        &mut self,
        credit: Self::Credit,
    ) -> Result<impl Accepted<'d, Self::Credit, Self::Error> + '_, Self::Error>;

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
    H: block::Initial = block::Response,
> {
    recv: &'a mut R,
    conn: &'a mut conn::Connection<'d, P, A, H>,
}

impl<'a, 'd, R, P, A, H> Pump<'a, 'd, R, P, A, H>
where
    R: Recv<'d>,
    P: rules::Policy,
    A: rules::Push,
    H: block::Initial,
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
        self.credits(0)
    }

    fn credits(&mut self, consumed: usize) -> Result<(), R::Error> {
        for _ in consumed..CREDIT_QUANTUM {
            let Some((id, bytes, resume)) = self.conn.events().poll_credit()? else {
                return Ok(());
            };
            self.settle(id, NonZero::new(bytes), resume)?;
        }
        Ok(())
    }

    fn settle(
        &mut self,
        id: Id,
        bytes: Option<NonZero<usize>>,
        resume: io::Resume,
    ) -> Result<(), R::Error> {
        if let Some(bytes) = bytes {
            self.recv.release(id, bytes)?;
        }
        if matches!(resume, io::Resume::Ready) {
            self.pump(id, None)?;
        }
        Ok(())
    }

    fn pump(&mut self, id: Id, token: Option<event::Token>) -> Result<(), R::Error> {
        let blocked = io::Receive::new(self.conn).blockage(id);
        if blocked == Some(true) || token.is_none() && blocked.is_none() {
            return Ok(());
        }
        let mut left = RECEIVE_QUANTUM;
        let mut input = self.recv.recv_stream(id)?;
        let (error, credit) = 'select: loop {
            let Receive::Segment {
                bytes,
                boundary,
                credit,
            } = input
            else {
                if matches!(input, Receive::Pending) {
                    return Ok(());
                }
                if left != RECEIVE_QUANTUM
                    || blocked.is_some()
                    || matches!(input, Receive::Finished)
                {
                    io::Receive::new(self.conn).finish(id, token)?;
                }
                if token.is_some() {
                    self.credit()?;
                }
                return Ok(());
            };
            let mut more = match Self::feed(self.conn, id, token, bytes, boundary) {
                Ok(more) => more,
                Err(error) => break (error, credit),
            };
            {
                let mut held = self.recv.accept(credit)?;
                loop {
                    left -= 1;
                    if token.is_some()
                        && let Some((stream, bytes, resume)) = self.conn.events().poll_credit()?
                    {
                        let pending = match NonZero::new(bytes) {
                            Some(bytes) if stream == id => {
                                held.release(bytes)?;
                                None
                            }
                            other => {
                                drop(held);
                                other
                            }
                        };
                        self.settle(stream, pending, resume)?;
                        self.credits(1)?;
                        break;
                    }
                    if !more || left == 0 {
                        break;
                    }
                    input = held.recv()?;
                    let Receive::Segment {
                        bytes,
                        boundary,
                        credit,
                    } = input
                    else {
                        continue 'select;
                    };
                    more = match Self::feed(self.conn, id, token, bytes, boundary) {
                        Ok(more) => more,
                        Err(error) => break 'select (error, credit),
                    };
                    held.merge(credit)?;
                }
            }
            if !more {
                return Ok(());
            }
            if left == 0 {
                return Ok(io::Receive::new(self.conn).defer(id)?);
            }
            input = self.recv.recv_stream(id)?;
        };
        self.recv.reject(credit);
        Err(error.into())
    }

    fn feed(
        conn: &mut conn::Connection<'d, P, A, H>,
        id: Id,
        token: Option<event::Token>,
        bytes: Shared<resident::State<'d>>,
        boundary: Boundary,
    ) -> Result<bool, conn::Error> {
        let status = io::Receive::new(conn)
            .hold_with(id, token, bytes, boundary)
            .status()?;
        Ok(status == Status::Open && matches!(boundary, Boundary::More))
    }
}
