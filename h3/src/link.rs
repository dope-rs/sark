//! Typed transport ownership boundary.

use o3::buffer::storage::Shared;
use std::num::NonZero;

use dope_quic::wire::stream::Id;
use o3::buffer::resident;
use sark_core::http::field::metadata::{
    block,
    section::{rules, state::decode::Head},
};
use sark_core::manifold::stream::Boundary;

use crate::conn::{self, event, io};

const RECEIVE_QUANTUM: usize = 32;
const CREDIT_QUANTUM: usize = 32;

type Receipt<C> = (C, NonZero<usize>);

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
        self.pump(id, Some(token), None).map(drop)
    }

    pub fn token(mut self, id: Id, token: u64) -> Result<(), R::Error> {
        let token = event::Token::new(token).ok_or(conn::Error::Identity { raw: token })?;
        self.pump(id, Some(token), None).map(drop)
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
            self.pump(id, None, None).map(drop)?;
        }
        Ok(())
    }

    pub(crate) fn pump(
        &mut self,
        id: Id,
        token: Option<event::Token>,
        mut head: Option<&mut Option<Head<P, H>>>,
    ) -> Result<Option<Receipt<R::Credit>>, R::Error> {
        let mut cursor = Ok(&mut *self.recv);
        for turn in 0..RECEIVE_QUANTUM {
            let selected = io::Receive::new(self.conn).select(id);
            let blocked = selected.blockage();
            if turn == 0 && (blocked == Some(true) || token.is_none() && blocked.is_none()) {
                return Ok(None);
            }
            let input = match &mut cursor {
                Ok(recv) => recv.recv_stream(id)?,
                Err(held) => Accepted::<R::Credit, R::Error>::recv(held)?,
            };
            let Receive::Segment {
                bytes,
                boundary,
                credit,
            } = input
            else {
                if matches!(input, Receive::Pending) {
                    return Ok(None);
                }
                drop(cursor);
                if turn != 0 || blocked.is_some() || matches!(input, Receive::Finished) {
                    let action = selected.feed::<&[u8]>(
                        token,
                        None,
                        conn::CreditMode::Open,
                        Boundary::End,
                        None,
                    )?;
                    action.finish(self.conn, id, io::Resume::Idle)?;
                }
                if token.is_some() {
                    self.credit()?;
                }
                return Ok(None);
            };
            let size = NonZero::new(bytes.len());
            let mut target = head.take();
            let result = selected
                .feed(
                    token,
                    Some(bytes),
                    conn::CreditMode::Held,
                    boundary,
                    target.as_deref_mut(),
                )
                .and_then(|action| action.finish(self.conn, id, io::Resume::Idle));
            let status = match result {
                Ok(status) => status,
                Err(error) => {
                    drop(cursor);
                    self.recv.reject(credit);
                    if let (Some(out), Some(token)) = (target, token)
                        && let Some(head) = out.take()
                    {
                        self.conn.events().restore(id, token, head, None)?;
                    }
                    return Err(error.into());
                }
            };
            if let Some(size) = size
                && target.is_some_and(|out| out.is_some())
            {
                return Ok(Some((credit, size)));
            }
            let held = {
                let current = cursor;
                match current {
                    Ok(recv) => recv.accept(credit)?,
                    Err(mut held) => {
                        Accepted::<R::Credit, R::Error>::merge(&mut held, credit)?;
                        held
                    }
                }
            };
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
                cursor = Ok(&mut *self.recv);
            } else {
                cursor = Err(held);
            }
            if status != Status::Open || boundary == Boundary::End {
                return Ok(None);
            }
        }
        io::Receive::new(self.conn).defer(id)?;
        Ok(None)
    }
}
