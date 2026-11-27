use o3::buffer::{hold, resident, segments::Source};
use sark_core::{
    life::{self, mode, owners},
    manifold::{schedule, stream::Boundary},
};
use sark_http::{
    field::metadata::section::rules,
    owner::{self, cause, evidence},
};

use crate::{
    conn::{self, event, machine, machine::streams},
    server::response::raw::Inline,
    stream,
};

enum State<'d> {
    Retained(Source<'d>),
    Inline(Inline),
}

impl<'d> State<'d> {
    fn send<F, E, K, M>(
        pending: &mut Option<Self>,
        conn: &mut machine::Connection<
            'd, crate::ServerRole, F, resident::Shared<'d>, rules::RejectPush, E,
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
        let Some(state) = pending.as_mut() else { return Ok(None); };
        let (outcome, empty) = match state {
            Self::Retained(body) => {
                let outcome = conn.streams().try_source::<true, _, _>(
                    stream, body, end, streams::Limit::QUANTUM, owner,
                )?;
                (outcome, body.is_empty())
            }
            Self::Inline(body) => {
                let outcome = conn.streams().try_to(
                    stream, body.as_slice(), &[], end, streams::Limit::QUANTUM,
                )?;
                let empty = match outcome {
                    conn::DataOutcome::Sent(written) => {
                        body.advance(written.get());
                        if M::ENABLED {
                            owner.apply(owner::Effect::new(
                                stream,
                                hold::Charge::from_commit(written.get(), 0, 0),
                                owner::Change::StagingReleased(cause::Staging::Buffered),
                            ));
                            owner.copied(stream, evidence::Copy {
                                read: written.get(), written: written.get(),
                                cause: evidence::Cause::Framed,
                            });
                        }
                        body.len() == 0
                    }
                    conn::DataOutcome::Ended => true,
                    conn::DataOutcome::Blocked(_) => false,
                };
                (outcome, empty)
            }
        };
        if empty { *pending = None; }
        Ok(Some(outcome))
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

    pub(super) fn new(body: Source<'d>) -> Self {
        Self { state: (!body.is_empty()).then_some(State::Retained(body)) }
    }

    pub(in crate::server) fn single(body: resident::Shared<'d>) -> Self {
        Self::new(Source::from(body))
    }

    pub(in crate::server) fn is_empty(&self) -> bool {
        self.state.is_none()
    }

    pub(in crate::server) fn len(&self) -> usize {
        match &self.state {
            Some(State::Retained(body)) => body.len(),
            Some(State::Inline(body)) => body.len(),
            None => 0,
        }
    }

    #[doc(hidden)]
    pub fn retention(&self) -> hold::Charge {
        match &self.state {
            Some(State::Retained(body)) => hold::Charge::from(body),
            Some(State::Inline(body)) => hold::Charge::from_commit(body.len(), 0, 0),
            None => hold::Charge::default(),
        }
    }

    #[doc(hidden)]
    pub fn turn<F: rules::Policy, E: event::Evidence>(
        &mut self,
        conn: &mut machine::Connection<
            'd, crate::ServerRole,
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
            'd, crate::ServerRole,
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
        use sark_core::manifold::Content;
        Ok(match body {
            Content::Owned(body) => {
                let mut body = body.into_storage();
                let body = o3::buffer::storage::Shared::try_from(&mut body)
                    .map_err(o3::buffer::storage::AllocError::Exhausted)
                    .map_err(sark_http::payload::owned::Error::Storage)?;
                Self::single(body.into())
            }
            Content::Retained(body) => Self::new(body),
            Content::Frozen(body) => Self::single(body.into_shared().into()),
            Content::Fixed(body) => Self::single(resident::Shared::from(body.as_slice())),
            Content::Stream(never) => match never {},
        })
    }
}
