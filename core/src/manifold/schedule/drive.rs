use o3::depot::{
    array::Index,
    queue::indexed::lanes::Table,
};

use crate::manifold::{
    self,
    schedule::{
        Block, CONTROL_READY, DATA_READY, Driver, LANES, Report, Step, Wait, WorkClass,
        policy::Policy,
    },
};

pub(super) trait Source {
    type Key: manifold::raw::Key;

    fn len(&self) -> usize;

    fn back(&self, lane: Index<LANES>) -> Option<Self::Key>;

    fn is_vacant(&self, lane: Index<LANES>) -> bool;

    fn turn(&mut self, lane: Index<LANES>, class: WorkClass) -> Turn<Self::Key>;
}

pub(super) struct Drive<'a, S> {
    domain: S,
    policy: &'a mut Policy,
    report: Report,
    remaining: usize,
}

pub(super) struct Uniform<'a, K: manifold::raw::Key, T, D> {
    domain: &'a mut Table<K, T, LANES>,
    driver: &'a mut D,
}

impl<'a, K, T, D> Drive<'a, Uniform<'a, K, T, D>>
where
    K: manifold::raw::Key,
    D: Driver<T, Key = K>,
{
    pub(super) fn new(
        domain: &'a mut Table<K, T, LANES>,
        policy: &'a mut Policy,
        driver: &'a mut D,
    ) -> Self {
        Self::with(Uniform { domain, driver }, policy)
    }
}

impl<'a, S: Source> Drive<'a, S> {
    pub(super) fn with(domain: S, policy: &'a mut Policy) -> Self {
        let left = domain.len();
        Self {
            domain,
            policy,
            report: Report::default(),
            remaining: left,
        }
    }

    pub(super) fn run<const ONE_ROUND: bool>(mut self) -> Report {
        while self.remaining != 0 {
            let tail = if self.policy.is_blocked() {
                None
            } else {
                self.domain.back(DATA_READY)
            };
            let has_data = tail.is_some();
            let control = !self.domain.is_vacant(CONTROL_READY);
            if !has_data && !control {
                break;
            }
            let both = has_data && control;
            let first = if both {
                Some(if self.policy.is_data_next() {
                    WorkClass::Data
                } else {
                    WorkClass::Control
                })
            } else {
                None
            };
            let mut activity = None;
            let mut done = false;

            let stop = 'round: {
                if matches!(first, Some(WorkClass::Data))
                    && let Some(last) = tail
                {
                    let outcome = match self.one(DATA_READY, WorkClass::Data) {
                        Turn::Ready(outcome) => outcome,
                        Turn::Empty | Turn::Blocked => break 'round true,
                    };
                    done = outcome.stream == last;
                    activity = Some(outcome.activity);
                }

                if control && self.remaining != 0 {
                    let outcome = match self.one(CONTROL_READY, WorkClass::Control) {
                        Turn::Ready(outcome) => outcome,
                        Turn::Empty | Turn::Blocked => break 'round true,
                    };
                    activity = Some(outcome.activity);
                }

                while tail.is_some() && !done && self.remaining != 0 && !self.policy.is_blocked() {
                    let outcome = match self.one(DATA_READY, WorkClass::Data) {
                        Turn::Ready(outcome) => outcome,
                        Turn::Empty => break,
                        Turn::Blocked => break 'round true,
                    };
                    done = Some(outcome.stream) == tail;
                    activity = Some(outcome.activity);
                }
                false
            };

            if let Some(activity) = activity {
                self.policy.finish_round(first.unwrap_or(activity));
            }
            if stop || ONE_ROUND {
                break;
            }
        }
        self.report
    }

    fn one(&mut self, source: Index<LANES>, class: WorkClass) -> Turn<S::Key> {
        const {
            assert!(size_of::<Turn<S::Key>>() == size_of::<Option<TurnOutcome<S::Key>>>());
        }
        let outcome = match self.domain.turn(source, class) {
            Turn::Ready(outcome) => outcome,
            turn => return turn,
        };
        match outcome.effect {
            Effect::None => {}
            Effect::Complete => self.report.completed += 1,
            Effect::BlockData => self.policy.block_data(),
        }
        self.remaining -= 1;
        self.report.turns += 1;
        Turn::Ready(outcome)
    }
}

impl<K, T, D> Source for Uniform<'_, K, T, D>
where
    K: manifold::raw::Key,
    D: Driver<T, Key = K>,
{
    type Key = K;

    fn len(&self) -> usize {
        self.domain.len()
    }

    fn back(&self, lane: Index<LANES>) -> Option<K> {
        self.domain.back(lane)
    }

    fn is_vacant(&self, lane: Index<LANES>) -> bool {
        self.domain.is_vacant(lane)
    }

    fn turn(&mut self, source: Index<LANES>, class: WorkClass) -> Turn<K> {
        let driver = &mut *self.driver;
        let Some(current) = self.domain.front(source) else {
            return Turn::Empty;
        };
        let Some(permit) = driver.permit() else {
            return Turn::Blocked;
        };
        let stream = current.key();
        let (step, activity) = driver.turn(permit, current, class).into_parts();
        let effect = match step {
            Step::Complete => Effect::Complete,
            Step::Blocked(block)
                if matches!((activity, block.wait()), (WorkClass::Data, Wait::Egress)) =>
            {
                Effect::BlockData
            }
            Step::Progress(_) | Step::Blocked(_) | Step::Idle => Effect::None,
        };
        let outcome = TurnOutcome::new(stream, activity, effect);
        Turn::Ready(outcome)
    }
}

pub(super) enum Turn<K> {
    Empty,
    Blocked,
    Ready(TurnOutcome<K>),
}

pub(super) enum Effect {
    None,
    Complete,
    BlockData,
}

pub(super) struct TurnOutcome<K> {
    stream: K,
    activity: WorkClass,
    effect: Effect,
}

impl<K> TurnOutcome<K> {
    pub(super) const fn new(stream: K, activity: WorkClass, effect: Effect) -> Self {
        Self {
            stream,
            activity,
            effect,
        }
    }
}
