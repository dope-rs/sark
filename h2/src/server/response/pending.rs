use core::mem;

use o3::buffer::{Residency as _, hold, resident, segments::Shape, write::consume::Consume as _};
use sark_core::{
    life::{self, mode, owners},
    manifold::{schedule, stream::Boundary},
};
use sark_http::{
    field::metadata::section::rules,
    owner::{self, cause, evidence},
};

use crate::{
    conn::{self, event, machine, machine::streams, outputs::payloads},
    server::response::raw::Inline,
    stream,
};

enum State<'d> {
    Retained {
        current: resident::Shared<'d>,
        segments: Shape<resident::Shared<'d>>,
    },
    Inline(Inline),
}

impl<'d> State<'d> {
    fn send<F, E, K, M>(
        pending: &mut Option<Self>,
        conn: &mut machine::Connection<
            crate::ServerRole,
            F,
            resident::Shared<'d>,
            rules::RejectPush,
            E,
        >,
        stream: stream::Key,
        end: Boundary,
        owner: &mut owners::Sink<'_, K, M>,
    ) -> Result<Option<conn::DataOutcome>, conn::Error>
    where
        F: rules::Policy,
        E: event::Evidence,
        K: Copy,
        M: life::Mode<K, stream::Key>,
    {
        let Some(state) = pending.as_mut() else {
            return Ok(None);
        };
        let (boundary, before) = match state {
            Self::Retained { current, segments } => {
                let before = if M::ENABLED {
                    hold::Charge::from_owner(current.len(), current.resident())
                } else {
                    hold::Charge::default()
                };
                let boundary = if segments.is_empty() {
                    end
                } else {
                    Boundary::More
                };
                let cap = payloads::Ledger::<resident::Shared<'d>>::MAX_MATERIALIZED_TAIL;
                if current.len() > cap || segments.len() > cap - current.len() {
                    let (outcome, body) = match conn.streams().retained().try_to(
                        stream,
                        mem::take(current),
                        boundary,
                        streams::Limit::QUANTUM,
                    ) {
                        Ok(result) => result,
                        Err((error, returned)) => {
                            *current = returned;
                            return Err(error);
                        }
                    };
                    Self::retained(owner, stream, before, &body, outcome);
                    *current = match body {
                        Some(body) => body,
                        None => match segments.pop_front() {
                            Some(body) => body,
                            None => {
                                *pending = None;
                                return Ok(Some(outcome));
                            }
                        },
                    };
                    return Ok(Some(outcome));
                }
                (boundary, before)
            }
            Self::Inline(body) => {
                let before = if M::ENABLED {
                    hold::Charge::from_commit(body.len(), 0, 0)
                } else {
                    hold::Charge::default()
                };
                (end, before)
            }
        };
        let bytes = match &*state {
            Self::Retained { current, .. } => current.as_ref(),
            Self::Inline(body) => body.as_slice(),
        };
        let outcome =
            conn.streams()
                .try_to(stream, bytes, &[], boundary, streams::Limit::QUANTUM)?;
        let more = match state {
            Self::Retained { current, .. } => match outcome {
                conn::DataOutcome::Sent(written) => {
                    current.consume_max(written.get());
                    !current.is_empty()
                }
                conn::DataOutcome::Ended => {
                    *current = resident::Shared::new();
                    false
                }
                conn::DataOutcome::Blocked(_) => true,
            },
            Self::Inline(body) => match outcome {
                conn::DataOutcome::Sent(written) => {
                    body.advance(written.get());
                    body.len() != 0
                }
                conn::DataOutcome::Ended => false,
                conn::DataOutcome::Blocked(_) => true,
            },
        };
        Self::buffered(owner, stream, before, more, outcome);
        if !more {
            if let Self::Retained { current, segments } = state
                && let Some(next) = segments.pop_front()
            {
                *current = next;
            } else {
                *pending = None;
            }
        }
        Ok(Some(outcome))
    }

    fn buffered<K, M>(
        owner: &mut owners::Sink<'_, K, M>,
        stream: stream::Key,
        before: hold::Charge,
        more: bool,
        outcome: conn::DataOutcome,
    ) where
        K: Copy,
        M: life::Mode<K, stream::Key>,
    {
        let conn::DataOutcome::Sent(written) = outcome else {
            return;
        };
        if !M::ENABLED {
            return;
        }
        let written = written.get();
        let freed = if before.is_empty() {
            hold::Charge::default()
        } else if more {
            hold::Charge::from_commit(written, 0, 0)
        } else {
            before
        };
        if !freed.is_empty() {
            owner.apply(owner::Effect::new(
                stream,
                freed,
                owner::Change::StagingReleased(cause::Staging::Buffered),
            ));
        }
        owner.copied(
            stream,
            evidence::Copy {
                read: written,
                written,
                cause: evidence::Cause::Framed,
            },
        );
    }

    fn retained<K, M>(
        owner: &mut owners::Sink<'_, K, M>,
        stream: stream::Key,
        before: hold::Charge,
        body: &Option<resident::Shared<'d>>,
        outcome: conn::DataOutcome,
    ) where
        K: Copy,
        M: life::Mode<K, stream::Key>,
    {
        if M::ENABLED
            && matches!(outcome, conn::DataOutcome::Sent(_))
            && body.is_some()
            && before.resident_bytes != 0
        {
            owner.apply(owner::Effect::new(
                stream,
                hold::Charge::from_split(before.resident_bytes),
                owner::Change::StagingAcquired(cause::Acquire::Split),
            ));
        }
    }
}

#[doc(hidden)]
pub struct Pending<'d> {
    state: Option<State<'d>>,
}

impl<'d> Pending<'d> {
    pub(super) const fn empty() -> Self {
        Self { state: None }
    }

    pub(super) fn inline(body: Inline) -> Self {
        Self {
            state: if body.len() == 0 { None } else { Some(State::Inline(body)) },
        }
    }

    pub(super) fn new(mut segments: Shape<resident::Shared<'d>>) -> Self {
        let state = match segments.pop_front() {
            Some(current) => Some(State::Retained { current, segments }),
            None => None,
        };
        Self { state }
    }

    pub(in crate::server) fn single(body: resident::Shared<'d>) -> Self {
        let state = if body.is_empty() {
            None
        } else {
            Some(State::Retained { current: body, segments: Shape::Empty })
        };
        Self { state }
    }

    pub(in crate::server) fn is_empty(&self) -> bool {
        self.state.is_none()
    }

    pub(in crate::server) fn len(&self) -> usize {
        match &self.state {
            Some(State::Retained { current, segments }) => current.len() + segments.len(),
            Some(State::Inline(body)) => body.len(),
            None => 0,
        }
    }

    #[doc(hidden)]
    pub fn retention(&self) -> hold::Charge {
        match &self.state {
            Some(State::Retained { current, segments }) => {
                let current = hold::Charge::from_owner(current.len(), current.resident());
                let tail = hold::Charge::from(segments);
                hold::Charge::from_commit(
                    current.logical_bytes.wrapping_add(tail.logical_bytes),
                    current.resident_bytes.wrapping_add(tail.resident_bytes),
                    current.owners.wrapping_add(tail.owners),
                )
            }
            Some(State::Inline(body)) => hold::Charge::from_commit(body.len(), 0, 0),
            None => hold::Charge::default(),
        }
    }

    #[doc(hidden)]
    pub fn turn<F: rules::Policy, E: event::Evidence>(
        &mut self,
        conn: &mut machine::Connection<
            crate::ServerRole,
            F,
            resident::Shared<'d>,
            rules::RejectPush,
            E,
        >,
        stream: stream::Key,
    ) -> Result<schedule::Turn<conn::DataBlock>, conn::Error> {
        let mut mode = mode::Disabled;
        let mut owner = owners::Sink::new(&mut mode, ());
        self.turn_seen(conn, stream, Boundary::End, &mut owner)
    }

    #[doc(hidden)]
    pub fn turn_seen<F, E, K, M>(
        &mut self,
        conn: &mut machine::Connection<
            crate::ServerRole,
            F,
            resident::Shared<'d>,
            rules::RejectPush,
            E,
        >,
        stream: stream::Key,
        end: Boundary,
        owner: &mut owners::Sink<'_, K, M>,
    ) -> Result<schedule::Turn<conn::DataBlock>, conn::Error>
    where
        F: rules::Policy,
        E: event::Evidence,
        K: Copy,
        M: life::Mode<K, stream::Key>,
    {
        let Some(outcome) = State::send(&mut self.state, conn, stream, end, owner)? else {
            return Ok(schedule::Turn::Idle);
        };
        let more = self.state.is_some();
        Ok(match outcome {
            conn::DataOutcome::Sent(_) | conn::DataOutcome::Ended if !more => {
                schedule::Turn::Complete
            }
            conn::DataOutcome::Sent(_) | conn::DataOutcome::Ended => schedule::Turn::Progress,
            conn::DataOutcome::Blocked(block) => schedule::Turn::Blocked(block),
        })
    }
}


impl<'d> Pending<'d> {
    pub(in crate::server) fn content(
        body: sark_core::manifold::Content<'d>,
    ) -> Result<Self, sark_http::payload::owned::Error> {
        use o3::base::Either;
        use sark_core::manifold::Bytes;
        Ok(match body {
            Either::Left(Bytes::Owned(mut body)) => {
                let body = o3::buffer::storage::Shared::try_from(&mut body)
                    .map_err(o3::buffer::storage::AllocError::Exhausted)
                    .map_err(sark_http::payload::owned::Error::Storage)?;
                Self::single(body.into())
            }
            Either::Left(Bytes::Retained(body)) => Self::single(body),
            Either::Left(Bytes::Frozen(body)) => Self::single(body.into_shared().into()),
            Either::Left(Bytes::Fixed(body)) => Self::single(resident::Shared::from(body.as_slice())),
            Either::Right(body) => Self::new(body.into()),
        })
    }
}
