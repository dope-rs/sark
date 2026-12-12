use core::convert::Infallible;
use o3::buffer::storage::Shared;

use crate::block::Plan;
use dope::core::driver::schedule::clock;
use o3::{
    buffer::resident,
    depot::{
        capacity,
        heap::{self, keyed},
    },
};
use sark_core::deadline::{
    self, config,
    control::{self, Change, State},
    timeline,
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{
        event, machine,
        machine::header::{self, Stage},
    },
    stream,
};

const _: () = assert!(core::mem::size_of::<Option<stream::Key>>() == core::mem::size_of::<u64>());

pub trait Policy<'d> {
    const ENABLED: bool = <Self::State as State<'d, stream::Key>>::ENABLED;
    type State: State<'d, stream::Key, Due: Into<Due>>;

    fn state(&self, capacity: capacity::Count) -> Result<Self::State, heap::Error>;

    fn controller<'a>(&self, state: &'a mut Self::State) -> Option<&'a mut Controller<'d>>;
}

impl<'d> Policy<'d> for control::Disabled {
    type State = ();

    fn state(&self, _: capacity::Count) -> Result<Self::State, heap::Error> {
        Ok(())
    }

    fn controller<'a>(&self, _: &'a mut Self::State) -> Option<&'a mut Controller<'d>> {
        None
    }
}

impl<'d> Policy<'d> for config::Config {
    type State = Controller<'d>;

    fn state(&self, capacity: capacity::Count) -> Result<Self::State, heap::Error> {
        Ok(Controller {
            inner: control::Policy::try_state(self, capacity)?,
            header: None,
        })
    }

    fn controller<'a>(&self, state: &'a mut Self::State) -> Option<&'a mut Controller<'d>> {
        Some(state)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Due {
    Exchange {
        key: stream::Key,
        phase: deadline::Phase,
    },
    Critical,
}

impl From<Infallible> for Due {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}

#[derive(Clone, Copy)]
struct Header<'d> {
    observed: header::Header,
    at: clock::Deadline<'d>,
}

pub struct Controller<'d> {
    inner: control::Control<'d, stream::Key>,
    header: Option<Header<'d>>,
}

impl<'d> Controller<'d> {
    pub(in crate::server) fn observe_head<F, E: event::Evidence>(
        &mut self,
        conn: &machine::Connection<'d, Plan, F, Shared<resident::State<'d>>, rules::RejectPush, E>,
        now: clock::Moment<'d>,
    ) -> Result<Change, keyed::Error<stream::Key>>
    where
        F: rules::Policy,
    {
        let observed = header::Header::read(conn);
        if self.header.map(|header| header.observed) == observed {
            return Ok(Change::Unchanged);
        }
        let before = self.deadline();
        if let Some(previous) = self.header.take()
            && let Some(key) = previous.observed.exchange
            && !conn.state().streams().has_owner(key)
        {
            self.inner.cancel(key);
        }
        let Some(observed) = observed else {
            return Ok(self.since(before));
        };
        let total_at = if let Some(key) = observed.exchange
            && observed.stage == Stage::Initial
        {
            let at = self.inner.window(deadline::Phase::Total, now);
            if let Some(at) = at {
                self.inner.set_total(key, at)?;
            }
            at
        } else {
            None
        };
        let head_at = self.inner.window(deadline::Phase::Head, now);
        if observed.stage == Stage::Other
            && head_at.is_some()
            && let Some(key) = observed.exchange
        {
            self.inner.cancel_phase(key, deadline::Phase::BodyIdle);
        }
        self.header = head_at.or(total_at).map(|at| Header { observed, at });
        Ok(self.since(before))
    }

    fn since(&self, before: Option<clock::Deadline<'d>>) -> Change {
        if before == self.deadline() {
            Change::Unchanged
        } else {
            Change::Changed
        }
    }

    fn settle(&self, before: Option<Option<clock::Deadline<'d>>>, change: Change) -> Change {
        match before {
            Some(before) => self.since(before),
            None => change,
        }
    }
}

impl<'d> State<'d, stream::Key> for Controller<'d> {
    const ENABLED: bool = true;
    type Due = Due;

    fn transition(
        &mut self,
        key: stream::Key,
        change: timeline::Transition,
        now: clock::Moment<'d>,
    ) -> Result<Change, keyed::Error<stream::Key>> {
        let before = self.header.is_some().then(|| self.deadline());
        let change = if change == timeline::Transition::HeadAdmitted
            && self.header.is_some_and(|header| {
                header.observed.exchange == Some(key) && header.observed.stage == Stage::Other
            }) {
            timeline::Transition::InputAdmitted
        } else {
            change
        };
        let change = self.inner.transition(key, change, now)?;
        Ok(self.settle(before, change))
    }

    fn config(&self) -> Option<&config::Config> {
        self.inner.config()
    }

    fn is_fresh(&self, key: stream::Key) -> bool {
        self.header
            .is_none_or(|header| header.observed.exchange != Some(key))
    }

    fn admit(
        &mut self,
        key: stream::Key,
        draft: control::Draft<'d>,
    ) -> Result<Change, keyed::Error<stream::Key>> {
        let before = self.header.is_some().then(|| self.deadline());
        let change = self.inner.admit(key, draft)?;
        Ok(self.settle(before, change))
    }

    fn set_total(
        &mut self,
        key: stream::Key,
        at: clock::Deadline<'d>,
    ) -> Result<(), keyed::Error<stream::Key>> {
        self.inner.set_total(key, at)
    }

    fn cancel(&mut self, key: stream::Key) -> Change {
        self.inner.cancel(key)
    }

    fn deadline(&self) -> Option<clock::Deadline<'d>> {
        let exchange = self.inner.deadline();
        let header = self.header.map(|header| header.at);
        match (exchange, header) {
            (Some(left), Some(right)) => Some(left.min(right)),
            (Some(at), None) | (None, Some(at)) => Some(at),
            (None, None) => None,
        }
    }

    fn poll_due(&mut self, now: clock::Moment<'d>) -> deadline::Poll<Due> {
        if let Some(header) = self.header
            && header.at <= now
            && self.inner.deadline().is_none_or(|at| header.at < at)
        {
            self.header = None;
            return deadline::Poll::Expired(Due::Critical);
        }
        match self.inner.poll_due(now) {
            deadline::Poll::Idle => deadline::Poll::Idle,
            deadline::Poll::Renewed => deadline::Poll::Renewed,
            deadline::Poll::Expired(due) => deadline::Poll::Expired(match self.header {
                Some(header) if header.observed.exchange == Some(due.key) => Due::Critical,
                Some(_) | None => Due::Exchange {
                    key: due.key,
                    phase: due.phase,
                },
            }),
        }
    }
}
