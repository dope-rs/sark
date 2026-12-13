use dope_quic::wire::stream::{Direction, Id};
use sark_core::http::field::metadata::{block, section::rules};
use sark_core::manifold::stream::Boundary;

mod control;
mod decoder;
mod push;
pub(in crate::conn::io::ingress) mod state;
pub(in crate::conn) mod table;
mod uni;

use crate::{
    conn,
    conn::{
        event,
        io::{
            Resume,
            ingress::{self, Parts, receive::Recv},
        },
    },
    link::Status,
};

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::conn) enum Barrier {
    #[default]
    Open,
    Queued,
    Held,
    Rejected,
    Discarding,
}

impl Barrier {
    fn is_blocked(self) -> bool {
        matches!(self, Self::Queued | Self::Held | Self::Rejected)
    }

    pub(in crate::conn) fn is_rejected(self) -> bool {
        matches!(self, Self::Rejected | Self::Discarding)
    }

    pub(in crate::conn) fn is_held(self) -> bool {
        self == Self::Held
    }
}

pub(super) fn drive<'d, const HELD: bool, P: rules::Policy, A: rules::Push, H: block::Initial>(
    conn: &mut conn::Connection<'d, P, A, H>,
    id: Id,
) -> Result<(), conn::Error> {
    let (mut parts, streams) = Parts::split(conn);
    if HELD || id.direction() == Direction::Bidi {
        let entry = match streams.entry_mut(id) {
            Some(entry) => entry,
            None if HELD => return Ok(()),
            None => {
                return Err(conn::Error::StreamMissing {
                    stream_id: id.get(),
                });
            }
        };
        if HELD {
            entry.release_data()?;
            if parts.ingress.receive_credits.is_full() {
                if parts.qpack.blocked.contains(id) || entry.body.recv.wait.is_some() {
                    return Err(conn::Error::DeferBlocked {
                        stream_id: id.get(),
                    });
                }
                return parts.park(id, &mut entry.body.recv);
            }
        }
        let input = entry.input();
        if let Some(state) = input.request {
            let read = request(&mut parts, id, input.recv, state);
            return complete(&mut parts, streams, id, Resume::Ready, read).map(drop);
        }
    }
    unidirectional(&mut parts, streams, id, Resume::Ready).map(drop)
}

pub(super) fn unidirectional<'d, P: rules::Policy, A: rules::Push, H: block::Initial>(
    parts: &mut Parts<'_, 'd, P, A, H>,
    streams: &mut table::Table<'d>,
    id: Id,
    resume: Resume,
) -> Result<Status, conn::Error> {
    match uni::resume(parts, streams, id, resume) {
        Ok(status) => Ok(status),
        Err(error) => rejected(parts, streams, id, error),
    }
}

fn rejected<'d, P: rules::Policy, A: rules::Push, H: block::Initial>(
    parts: &mut Parts<'_, 'd, P, A, H>,
    streams: &mut table::Table<'d>,
    id: Id,
    error: conn::Error,
) -> Result<Status, conn::Error> {
    let error = match error {
        conn::Error::Content { error, .. } => event::Rejection::Content(error),
        conn::Error::Malformed { kind, .. } => event::Rejection::Malformed { kind },
        error => return Err(error),
    };
    let vacancy = ingress::try_event(&mut parts.ingress.events)?;
    let token = streams.reject(id)?;
    vacancy.push_front(event::Event::Rejected {
        stream_id: token,
        error,
    });
    Ok(Status::Suspended)
}

pub(super) struct Request {
    released: usize,
    held: bool,
    boundary: Boundary,
    wake: Option<Id>,
}

pub(super) fn request<'d, P: rules::Policy, A: rules::Push, H: block::Initial>(
    parts: &mut Parts<'_, 'd, P, A, H>,
    id: Id,
    recv: &mut Recv<'d>,
    state: &mut state::State,
) -> Result<Request, conn::Error> {
    let boundary = recv.boundary;
    let mut released = 0;
    let (status, wake) =
        match state::ingest::<false, _, _, _>(parts, id, recv, state, 0, boundary, &mut released) {
            Ok(result) => result,
            Err(error) => {
                parts.release(id, released, Resume::Idle)?;
                return Err(error);
            }
        };
    Ok(Request {
        released,
        held: status == Status::Suspended,
        boundary,
        wake,
    })
}

pub(super) fn complete<'d, P: rules::Policy, A: rules::Push, H: block::Initial>(
    parts: &mut Parts<'_, 'd, P, A, H>,
    streams: &mut table::Table<'d>,
    id: Id,
    resume: Resume,
    read: Result<Request, conn::Error>,
) -> Result<Status, conn::Error> {
    let Request {
        released,
        held,
        boundary,
        wake,
    } = match read {
        Ok(read) => read,
        Err(error) => return rejected(parts, streams, id, error),
    };
    if let Some(ready) = wake
        && let Some(recv) = streams.recv_mut(ready)
    {
        parts.park(ready, recv)?;
    }
    let (resume, status) = settle(held, boundary, resume);
    parts.release(id, released, resume)?;
    match status {
        Some(status) => Ok(status),
        None => streams.close(id),
    }
}

fn settle(held: bool, boundary: Boundary, resume: Resume) -> (Resume, Option<Status>) {
    match (held, boundary) {
        (true, _) => (Resume::Idle, Some(Status::Suspended)),
        (false, Boundary::End) => (Resume::Idle, None),
        (false, Boundary::More) => (resume, Some(Status::Open)),
    }
}
