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
    staging::Staging,
    timeline,
};
use sark_http::field::metadata::section::rules;

use crate::conn::{
    event, machine,
    machine::header::{self, Stage},
};

const _: () = assert!(core::mem::size_of::<Option<crate::Key>>() == core::mem::size_of::<u64>());

pub trait Policy<'d> {
    const ENABLED: bool = <Self::State as State<'d, crate::Key>>::ENABLED;
    type State: State<'d, crate::Key, Due: Into<Due>>;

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
        key: crate::Key,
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
enum Header<'d> {
    Critical(header::Header, clock::Deadline<'d>),
    Waiting(crate::Key),
}

impl Header<'_> {
    fn opening(self) -> Option<crate::Key> {
        match self {
            Self::Waiting(key) => Some(key),
            Self::Critical(observed, _) => match observed.stage {
                Stage::Initial => observed.exchange,
                Stage::Other => None,
            },
        }
    }
}

pub struct Controller<'d> {
    inner: control::Control<'d, crate::Key>,
    header: Option<Header<'d>>,
}

impl<'d> Controller<'d> {
    pub(in crate::server) fn observe_head<F, E: event::Evidence>(
        &mut self,
        conn: &machine::Connection<'d, Plan, F, Shared<resident::State<'d>>, rules::RejectPush, E>,
        now: clock::Moment<'d>,
    ) -> Result<Change, keyed::Error<crate::Key>>
    where
        F: rules::Policy,
    {
        let observed = header::Header::read(conn);
        if (self.header.is_none() && observed.is_none())
            || matches!(self.header, Some(Header::Critical(prior, _)) if Some(prior) == observed)
        {
            return Ok(Change::Unchanged);
        }
        let opening = self.header.and_then(Header::opening);
        if let Some(key) = opening
            && observed.is_none()
            && header::Header::has_head(conn, key)
        {
            if matches!(self.header, Some(Header::Waiting(_))) {
                return Ok(Change::Unchanged);
            }
            return Ok(self.release_head(Some(key)));
        }
        let exchange = self.inner.deadline();
        let before = self.earliest(exchange);
        let previous = self.header.take();
        let removed = if let Some(key) = opening {
            self.inner.cancel(key)
        } else if let Some(Header::Critical(prior, _)) = previous
            && let Some(key) = prior.exchange
            && observed.is_none_or(|next| next.exchange != Some(key))
            && !conn.state().streams().has_owner(key)
        {
            self.inner.cancel(key)
        } else {
            Change::Unchanged
        };
        let after = if let Some(observed) = observed {
            let mut at = self.inner.window(deadline::Phase::Head, now);
            if let Some(key) = observed.exchange {
                if observed.stage == Stage::Initial {
                    if let Some(total) = self.inner.window(deadline::Phase::Total, now) {
                        self.inner.set_total(key, total)?;
                        at = at.or(Some(total));
                    }
                } else if at.is_some() {
                    self.inner.cancel_phase(key, deadline::Phase::BodyIdle);
                }
            }
            self.header = at.map(|at| Header::Critical(observed, at));
            self.deadline()
        } else if removed == Change::Changed {
            self.inner.deadline()
        } else {
            exchange
        };
        Ok(Self::compare(before, after))
    }

    fn release_head(&mut self, waiting: Option<crate::Key>) -> Change {
        let previous = self.header;
        self.header = waiting.map(Header::Waiting);
        if let Some(Header::Critical(_, at)) = previous
            && self.inner.deadline().is_none_or(|due| at < due)
        {
            Change::Changed
        } else {
            Change::Unchanged
        }
    }

    fn earliest(&self, exchange: Option<clock::Deadline<'d>>) -> Option<clock::Deadline<'d>> {
        match self.header {
            Some(Header::Critical(_, at)) => Some(exchange.map_or(at, |due| due.min(at))),
            Some(Header::Waiting(_)) | None => exchange,
        }
    }

    fn compare(before: Option<clock::Deadline<'d>>, after: Option<clock::Deadline<'d>>) -> Change {
        if before == after {
            Change::Unchanged
        } else {
            Change::Changed
        }
    }
}

impl<'d> State<'d, crate::Key> for Controller<'d> {
    const ENABLED: bool = true;
    type Due = Due;
    type Staged = Staging<crate::Key>;

    fn transition(
        &mut self,
        key: crate::Key,
        change: timeline::Transition,
        now: clock::Moment<'d>,
    ) -> Result<Change, keyed::Error<crate::Key>> {
        let change = match change {
            timeline::Transition::Open => {
                if let Some(applied) = self.take_open(key) {
                    return Ok(applied);
                }
                change
            }
            timeline::Transition::BodyProgress => {
                self.inner.step(key, change, now)?;
                return Ok(Change::Unchanged);
            }
            timeline::Transition::HeadAdmitted
                if matches!(self.header, Some(Header::Critical(observed, _))
                    if observed.exchange == Some(key) && observed.stage == Stage::Other) =>
            {
                timeline::Transition::InputAdmitted
            }
            step => step,
        };
        let before = self.deadline();
        self.inner.step(key, change, now)?;
        Ok(Self::compare(before, self.deadline()))
    }

    fn config(&self) -> Option<&config::Config> {
        self.inner.config()
    }

    fn take_open(&mut self, key: crate::Key) -> Option<Change> {
        if self.header.and_then(Header::opening) == Some(key) {
            Some(self.release_head(None))
        } else {
            None
        }
    }

    fn admit(
        &mut self,
        key: crate::Key,
        draft: control::Draft<'d>,
    ) -> Result<Change, keyed::Error<crate::Key>> {
        let Some(header) = self.header else {
            return self.inner.admit(key, draft);
        };
        let before = self.deadline();
        if let Some(stale) = header.opening() {
            self.header = None;
            self.inner.cancel(stale);
        }
        self.inner.insert(key, draft)?;
        Ok(Self::compare(before, self.deadline()))
    }

    fn set_total(
        &mut self,
        key: crate::Key,
        at: clock::Deadline<'d>,
    ) -> Result<(), keyed::Error<crate::Key>> {
        self.inner.set_total(key, at)
    }

    fn cancel(&mut self, key: crate::Key) -> Change {
        self.inner.cancel(key)
    }

    fn deadline(&self) -> Option<clock::Deadline<'d>> {
        self.earliest(self.inner.deadline())
    }

    fn poll_due(&mut self, now: clock::Moment<'d>) -> deadline::Poll<Due> {
        if let Some(Header::Critical(_, at)) = self.header
            && at <= now
            && self.inner.deadline().is_none_or(|next| at < next)
        {
            self.header = None;
            return deadline::Poll::Expired(Due::Critical);
        }
        match self.inner.poll_due(now) {
            deadline::Poll::Idle => deadline::Poll::Idle,
            deadline::Poll::Renewed => deadline::Poll::Renewed,
            deadline::Poll::Expired(due) => {
                if matches!(self.header, Some(Header::Critical(observed, _))
                    if observed.exchange == Some(due.key))
                {
                    return deadline::Poll::Expired(Due::Critical);
                }
                if matches!(self.header, Some(Header::Waiting(key)) if key == due.key) {
                    self.header = None;
                }
                deadline::Poll::Expired(Due::Exchange {
                    key: due.key,
                    phase: due.phase,
                })
            }
        }
    }
}
