use std::{cmp, ops::Add};

use crate::{
    life::{self, exchange},
    manifold::deadline::{
        self,
        config::{Config, Window},
    },
};

const PHASE_LANES: usize = 3;

/// One scheduled phase expiry.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Expiry<P> {
    pub at: P,
    pub phase: deadline::Phase,
}

impl<P: Ord> Ord for Expiry<P> {
    fn cmp(&self, other: &Self) -> cmp::Ordering {
        match self.at.cmp(&other.at) {
            cmp::Ordering::Equal => self.phase.cmp(&other.phase),
            order => order,
        }
    }
}

impl<P: Ord> PartialOrd for Expiry<P> {
    fn partial_cmp(&self, other: &Self) -> Option<cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// One protocol-neutral exchange lifetime transition.
#[repr(u8)]
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Transition {
    /// Starts the exchange without extending a total admitted by its raw head.
    Open,
    AwaitingHead,
    HeadAdmitted,
    InputAdmitted,
    BodyProgress,
    InputFinished,
    HandlerStarted,
    ResponseReady,
    ResponseCommitted,
    Retired,
}

impl Transition {
    pub fn of<C, K>(event: life::Event<C, K>) -> Option<(exchange::Id<C, K>, Self)> {
        match event {
            life::Event::ExchangeOpened(exchange) => Some((exchange, Self::Open)),
            life::Event::HeadAdmitted(exchange) => Some((exchange, Self::HeadAdmitted)),
            life::Event::InputFinished(exchange) => Some((exchange, Self::InputFinished)),
            life::Event::ResponseCommitted { exchange, .. } => {
                Some((exchange, Self::ResponseCommitted))
            }
            life::Event::ExchangeRetired(exchange) => Some((exchange, Self::Retired)),
            life::Event::SessionOpened(_)
            | life::Event::SessionEstablished(_)
            | life::Event::PreAdmissionReserved { .. }
            | life::Event::PreAdmissionReleased { .. }
            | life::Event::RequestOwnerAcquired { .. }
            | life::Event::RequestOwnerScopeClosed(_)
            | life::Event::InputFailed { .. }
            | life::Event::BuildReady(_)
            | life::Event::TaskAdmitted(_)
            | life::Event::TaskPollPending(_)
            | life::Event::TaskPollReady(_)
            | life::Event::TaskCancelled(_)
            | life::Event::ResponseBodyCopied { .. }
            | life::Event::ResponseOwnership(_)
            | life::Event::Terminal { .. }
            | life::Event::ExchangeDeadlineExpired { .. }
            | life::Event::SessionClosing(_)
            | life::Event::SessionClosed(_) => None,
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Change {
    Unchanged,
    Changed,
}

impl Change {
    const fn merge(self, other: Self) -> Self {
        match self {
            Self::Unchanged => other,
            Self::Changed => self,
        }
    }
}

/// Linear total, ingress, and work lanes for one exchange.
/// Body progress stays lazy until an enclosing schedule visits the old root.
#[derive(Clone, Copy)]
pub struct Timeline<P> {
    scheduled: [Option<Expiry<P>>; PHASE_LANES],
    body_progress: Option<P>,
}

impl<P: Copy + Ord> Timeline<P> {
    pub const EMPTY: Self = Self {
        scheduled: [None; PHASE_LANES],
        body_progress: None,
    };

    pub fn transition(
        &mut self,
        config: &Config,
        step: Transition,
        now: impl Copy + Add<Window, Output = P>,
    ) -> deadline::Mutation {
        let before = (step != Transition::BodyProgress).then(|| self.next());
        if self.apply(config, step, now) == Change::Changed {
            deadline::Mutation::changed(before.is_some_and(|previous| previous != self.next()))
        } else {
            deadline::Mutation::Unchanged
        }
    }

    pub(super) fn apply(
        &mut self,
        config: &Config,
        step: Transition,
        now: impl Copy + Add<Window, Output = P>,
    ) -> Change {
        match step {
            Transition::Open => {
                if self.get(deadline::Phase::Total).is_some() {
                    return Change::Unchanged;
                }
                let total = config.deadline(deadline::Phase::Total, now);
                self.insert_at(total, deadline::Phase::Total)
            }
            Transition::AwaitingHead => {
                let total = config.deadline(deadline::Phase::Total, now);
                let head = config.deadline(deadline::Phase::Head, now);
                self.insert_at(total, deadline::Phase::Total)
                    .merge(self.insert_at(head, deadline::Phase::Head))
            }
            Transition::HeadAdmitted => {
                let body = config.deadline(deadline::Phase::BodyIdle, now);
                self.remove(deadline::Phase::Head)
                    .merge(self.insert_at(body, deadline::Phase::BodyIdle))
            }
            Transition::InputAdmitted => self.remove(deadline::Phase::Head),
            Transition::BodyProgress => self.progress(config, now),
            Transition::InputFinished => self.remove(deadline::Phase::BodyIdle),
            Transition::HandlerStarted => {
                let handler = config.deadline(deadline::Phase::Handler, now);
                self.insert_at(handler, deadline::Phase::Handler)
            }
            Transition::ResponseReady => {
                let admit = config.deadline(deadline::Phase::ResponseAdmission, now);
                self.remove(deadline::Phase::Handler)
                    .merge(self.insert_at(admit, deadline::Phase::ResponseAdmission))
            }
            Transition::ResponseCommitted => self
                .remove(deadline::Phase::Handler)
                .merge(self.remove(deadline::Phase::ResponseAdmission)),
            Transition::Retired => self.clear(),
        }
    }

    pub fn next(&self) -> Option<Expiry<P>> {
        self.scheduled.iter().flatten().copied().min()
    }

    pub fn pop_due(&mut self, now: P) -> Option<Expiry<P>> {
        loop {
            let item = self.next().filter(|item| item.at <= now)?;
            if self.refresh(item.at) == Change::Changed {
                continue;
            }
            self.clear_phase(item.phase);
            return Some(item);
        }
    }

    pub fn is_empty(&self) -> bool {
        self.scheduled.iter().all(Option::is_none)
    }

    pub(super) fn get(&self, phase: deadline::Phase) -> Option<Expiry<P>> {
        self.resident(phase).filter(|item| item.phase == phase)
    }

    pub(super) fn resident(&self, phase: deadline::Phase) -> Option<Expiry<P>> {
        self.scheduled[phase.lane()]
    }

    pub(super) fn insert(&mut self, at: P, phase: deadline::Phase) -> Change {
        let lane = phase.lane();
        let item = Expiry { at, phase };
        if self.scheduled[lane] == Some(item) {
            return Change::Unchanged;
        }
        self.set(at, phase);
        Change::Changed
    }

    pub(super) fn set(&mut self, at: P, phase: deadline::Phase) {
        let lane = phase.lane();
        if lane == deadline::Phase::BodyIdle.lane() {
            self.body_progress = None;
        }
        self.scheduled[lane] = Some(Expiry { at, phase });
    }

    fn remove(&mut self, phase: deadline::Phase) -> Change {
        let lane = phase.lane();
        let Some(item) = self.scheduled[lane] else {
            return Change::Unchanged;
        };
        if item.phase != phase {
            return Change::Unchanged;
        }
        self.clear_phase(phase);
        Change::Changed
    }

    pub(super) fn clear_phase(&mut self, phase: deadline::Phase) {
        self.scheduled[phase.lane()] = None;
        if phase == deadline::Phase::BodyIdle {
            self.body_progress = None;
        }
    }

    /// Checks the active idle lane once before evaluating and retaining progress.
    pub fn progress(
        &mut self,
        config: &Config,
        now: impl Copy + Add<Window, Output = P>,
    ) -> Change {
        if self.get(deadline::Phase::BodyIdle).is_none() {
            return Change::Unchanged;
        }
        let Some(at) = config.deadline(deadline::Phase::BodyIdle, now) else {
            return Change::Unchanged;
        };
        if self.body_progress.is_some_and(|idle| idle >= at) {
            return Change::Unchanged;
        }
        self.body_progress = Some(at);
        Change::Changed
    }

    pub(super) fn refresh(&mut self, current: P) -> Change {
        let Some(at) = self.body_progress.take() else {
            return Change::Unchanged;
        };
        if at <= current {
            return Change::Unchanged;
        }
        self.scheduled[deadline::Phase::BodyIdle.lane()] = Some(Expiry {
            at,
            phase: deadline::Phase::BodyIdle,
        });
        Change::Changed
    }

    pub(super) fn clear(&mut self) -> Change {
        if self.is_empty() && self.body_progress.is_none() {
            return Change::Unchanged;
        }
        *self = Self::EMPTY;
        Change::Changed
    }

    fn insert_at(&mut self, at: Option<P>, phase: deadline::Phase) -> Change {
        match at {
            Some(at) => self.insert(at, phase),
            None => Change::Unchanged,
        }
    }
}

const _: () = {
    assert!(std::mem::size_of::<Transition>() == 1);
    assert!(std::mem::align_of::<Transition>() == 1);
    assert!(!std::mem::needs_drop::<Transition>());
    assert!(std::mem::size_of::<Expiry<u64>>() <= std::mem::size_of::<deadline::Scheduled<u64>>());
    assert!(
        std::mem::align_of::<Expiry<u64>>() == std::mem::align_of::<deadline::Scheduled<u64>>()
    );
};
