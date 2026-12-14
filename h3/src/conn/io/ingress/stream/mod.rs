use dope_quic::wire::stream::{Direction, Id};
use sark_core::http::field::metadata::{
    block,
    section::{rules, state::decode::Head},
};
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
            ingress::{
                self, Parts,
                receive::{Extent, Recv, Segment},
            },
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
        let mut slot = match streams.occupied(id) {
            Some(entry) => entry,
            None if HELD => return Ok(()),
            None => {
                return Err(conn::Error::StreamMissing {
                    stream_id: id.get(),
                });
            }
        };
        let entry = slot.get_mut();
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
        let action = read(&mut parts, id, &mut entry.body, Resume::Ready, None);
        if matches!(action, Action::Close(_)) {
            slot.clear();
        }
        return action.finish(conn, id, Resume::Ready).map(drop);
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

pub(crate) enum Action {
    Keep(Status),
    Close(Result<Status, conn::Error>),
    Fail(conn::Error),
    Wake(Id, usize, Resume, Option<Status>),
    Uni,
}

pub(super) fn feed<'d, P: rules::Policy, A: rules::Push, H: block::Initial>(
    parts: &mut Parts<'_, 'd, P, A, H>,
    input: table::Input<'_, 'd>,
    id: Id,
    token: Option<event::Token>,
    extent: Extent<impl Segment<'d>>,
    head: Option<&mut Option<Head<P, H>>>,
) -> Result<Action, conn::Error> {
    use table::{Body, Input, State};
    let other = match input {
        Input::Live(mut slot) => {
            let body = &mut slot.get_mut().body;
            body.recv.verify(token)?;
            body.recv.append(extent)?;
            let action = read(parts, id, body, Resume::Idle, None);
            if matches!(action, Action::Close(_)) {
                slot.clear();
            }
            return Ok(action);
        }
        Input::New(slot) => {
            let head = head.filter(|_head| {
                parts.ingress.waiters.is_empty()
                    && parts.qpack.blocked.is_empty()
                    && (parts.qpack.qpack_encoder.maximum() == 0
                        || parts.session.qpack_encoder.is_some())
            });
            let recv = Recv::try_new(&parts.ingress.segments, token.unwrap_or_else(|| id.into()))?;
            let mut body = Body {
                recv,
                state: State::Request(state::State::default()),
            };
            let result = body
                .recv
                .append(extent)
                .map(|()| read(parts, id, &mut body, Resume::Idle, head));
            if !matches!(result, Ok(Action::Close(_))) {
                slot.insert(body);
            }
            return result;
        }
        Input::Uni(slot) => {
            let recv = Recv::try_new(&parts.ingress.segments, token.unwrap_or_else(|| id.into()))?;
            &mut slot
                .insert(Body {
                    recv,
                    state: State::Uni,
                })
                .detach()
                .body
                .recv
        }
        Input::Critical(recv) => {
            recv.verify(token)?;
            recv
        }
    };
    other.append(extent)?;
    Ok(Action::Uni)
}

fn read<'d, P: rules::Policy, A: rules::Push, H: block::Initial>(
    parts: &mut Parts<'_, 'd, P, A, H>,
    id: Id,
    body: &mut table::Body<'d>,
    resume: Resume,
    mut head: Option<&mut Option<Head<P, H>>>,
) -> Action {
    let (recv, table::State::Request(state)) = body.parts() else {
        return Action::Uni;
    };
    let boundary = recv.boundary;
    let mut released = 0;
    let target = state::Delivery::Request(head.as_deref_mut());
    let read =
        state::ingest::<false, P, A, H>(parts, id, recv, state, target, boundary, &mut released);
    let (status, wake) = match read {
        Ok(result) => result,
        Err(error) => {
            let receipt = parts.release(id, released, Resume::Idle);
            return Action::Fail(receipt.err().unwrap_or(error));
        }
    };
    let (resume, status) = settle(status == Status::Suspended, boundary, resume);
    if let Some(ready) = wake {
        return Action::Wake(ready, released, resume, status);
    }
    if head.is_none_or(|out| out.is_none())
        && let Err(error) = parts.release(id, released, resume)
    {
        return Action::Fail(error);
    }
    match status {
        Some(status) => Action::Keep(status),
        None => Action::Close(recv.closed(id)),
    }
}

impl Action {
    pub(crate) fn finish<P: rules::Policy, A: rules::Push, H: block::Initial>(
        self,
        conn: &mut conn::Connection<'_, P, A, H>,
        id: Id,
        resume: Resume,
    ) -> Result<Status, conn::Error> {
        let (mut parts, streams) = Parts::split(conn);
        let (ready, released, resume, status) = match self {
            Self::Keep(status) => return Ok(status),
            Self::Close(result) => return result,
            Self::Fail(error) => return rejected(&mut parts, streams, id, error),
            Self::Uni => return unidirectional(&mut parts, streams, id, resume),
            Self::Wake(ready, released, resume, status) => (ready, released, resume, status),
        };
        if let Some(recv) = streams.recv_mut(ready) {
            parts.park(ready, recv)?;
        }
        parts.release(id, released, resume)?;
        match status {
            Some(status) => Ok(status),
            None => streams.close(id),
        }
    }
}

fn settle(held: bool, boundary: Boundary, resume: Resume) -> (Resume, Option<Status>) {
    match (held, boundary) {
        (true, _) => (Resume::Idle, Some(Status::Suspended)),
        (false, Boundary::End) => (Resume::Idle, None),
        (false, Boundary::More) => (resume, Some(Status::Open)),
    }
}
