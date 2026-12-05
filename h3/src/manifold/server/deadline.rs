use std::convert::Infallible;

use dope::core::driver::schedule::clock;
use o3::depot::{
    arena::{hash::runtime, slab::key},
    capacity, heap,
};
use sark_core::deadline::{self, config, timeline};

use crate::{frame, manifold, manifold::requests};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Schedule(deadline::Error<key::Handle<runtime::Domain<requests::Tag>>>),
}

impl Error {
    pub(in crate::manifold) const fn code(self) -> frame::ErrorCode {
        match self {
            Self::Schedule(_) => frame::ErrorCode::Internal,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Due {
    pub(in crate::manifold) key: key::Handle<runtime::Domain<requests::Tag>>,
    pub(in crate::manifold) phase: deadline::Phase,
}

pub(super) enum Expire {
    Target(manifold::Error),
    Credit(manifold::Error),
    Stop(manifold::Error),
    Request(requests::Error),
    Schedule(Error),
}

/// Connection-local request deadline state for the finite policy.
pub struct Controller<'d> {
    config: config::Config,
    book: deadline::Agenda<
        key::Handle<runtime::Domain<requests::Tag>>,
        clock::Deadline<'d>,
        Infallible,
    >,
}

#[derive(Clone, Copy, Default)]
pub struct Disabled;

/// Compile-time request deadline policy and its exact connection state.
pub trait Policy<'d> {
    type State: State<'d>;

    fn try_state(&self, cap: capacity::Count) -> Result<Self::State, heap::Error>;
}

pub trait State<'d> {
    fn transition(
        &mut self,
        id: requests::Id,
        change: timeline::Transition,
        now: clock::Moment<'d>,
    ) -> Result<(), Error>;

    fn deadline(&self) -> Option<clock::Deadline<'d>>;

    fn poll_due(&mut self, now: clock::Moment<'d>) -> deadline::Poll<Due>;
}

impl<'d> Policy<'d> for Disabled {
    type State = Self;

    fn try_state(&self, _: capacity::Count) -> Result<Self::State, heap::Error> {
        Ok(Self)
    }
}

impl<'d> State<'d> for Disabled {
    fn transition(
        &mut self,
        _: requests::Id,
        _: timeline::Transition,
        _: clock::Moment<'d>,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn deadline(&self) -> Option<clock::Deadline<'d>> {
        None
    }

    fn poll_due(&mut self, _: clock::Moment<'d>) -> deadline::Poll<Due> {
        deadline::Poll::Idle
    }
}

impl<'d> Policy<'d> for config::Config {
    type State = Controller<'d>;

    fn try_state(&self, cap: capacity::Count) -> Result<Self::State, heap::Error> {
        Ok(Controller {
            config: *self,
            book: deadline::Agenda::try_new(cap)?,
        })
    }
}

impl<'d> State<'d> for Controller<'d> {
    fn transition(
        &mut self,
        id: requests::Id,
        change: timeline::Transition,
        now: clock::Moment<'d>,
    ) -> Result<(), Error> {
        self.book
            .transition(id.entry(), &self.config, change, now)
            .map_err(Error::Schedule)
    }

    fn deadline(&self) -> Option<clock::Deadline<'d>> {
        deadline::Book::peek(&self.book).map(|entry| entry.1.at)
    }

    fn poll_due(&mut self, now: clock::Moment<'d>) -> deadline::Poll<Due> {
        let expired = match deadline::Book::poll_due(&mut self.book, now.into()) {
            deadline::Poll::Idle => return deadline::Poll::Idle,
            deadline::Poll::Renewed => return deadline::Poll::Renewed,
            deadline::Poll::Expired(expired) => expired,
        };
        match expired.scheduled.action {
            deadline::Action::Expire(phase) => deadline::Poll::Expired(Due {
                key: expired.key,
                phase,
            }),
            deadline::Action::Wake(never) => match never {},
        }
    }
}
