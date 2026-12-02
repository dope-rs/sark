use crate::manifold::{
    self,
    schedule::{Block, Entry, Report, Runtime, Wait, WorkClass, policy::Policy},
};
use core::{cell, marker};
use o3::depot::array::Index;

enum Phase {
    Start,
    FirstData,
    Control,
    Data,
}

struct State<K> {
    report: Report,
    remaining: usize,
    tail: Option<K>,
    first: Option<WorkClass>,
    control: bool,
    activity: Option<WorkClass>,
    phase: Phase,
}

pub struct Round<'a, K: manifold::raw::Key, T, B: Block, const N: usize, const ONCE: bool> {
    runtime: &'a mut Runtime<K, T, B, N>,
    state: State<K>,
}

#[must_use = "consume the admitted turn after its resident entry"]
pub struct Advance<'a, K, B> {
    state: &'a mut State<K>,
    policy: &'a mut Policy,
    stream: K,
    source: WorkClass,
    block: marker::PhantomData<cell::Cell<B>>,
}

impl<'a, K: manifold::raw::Key, T, B: Block, const N: usize, const ONCE: bool>
    Round<'a, K, T, B, N, ONCE>
{
    pub(super) fn new(runtime: &'a mut Runtime<K, T, B, N>) -> Self {
        let remaining = runtime.len();
        Self {
            runtime,
            state: State {
                remaining,
                report: Report::default(),
                tail: None,
                first: None,
                control: false,
                activity: None,
                phase: Phase::Start,
            },
        }
    }

    pub fn next(&mut self) -> Option<(Entry<'_, K, T, N>, Advance<'_, K, B>)> {
        let domain = &mut self.runtime.records.slots;
        let policy = &mut self.runtime.policy;
        let state = &mut self.state;
        let class = loop {
            if state.remaining == 0 {
                return None;
            }
            match state.phase {
                Phase::Start => {
                    state.tail = if policy.is_blocked() {
                        None
                    } else {
                        domain.back(Index::at::<1>())
                    };
                    state.control = !domain.is_vacant(Index::at::<0>());
                    if state.tail.is_none() && !state.control {
                        return None;
                    }
                    state.first = if state.tail.is_some() && state.control {
                        Some(if policy.is_data_next() {
                            WorkClass::Data
                        } else {
                            WorkClass::Control
                        })
                    } else {
                        None
                    };
                    state.phase = if matches!(state.first, Some(WorkClass::Data)) {
                        Phase::FirstData
                    } else {
                        Phase::Control
                    };
                }
                Phase::FirstData => {
                    state.phase = Phase::Control;
                    break WorkClass::Data;
                }
                Phase::Control => {
                    state.phase = Phase::Data;
                    if state.control {
                        break WorkClass::Control;
                    }
                }
                Phase::Data => {
                    if state.tail.is_some() && !policy.is_blocked() {
                        break WorkClass::Data;
                    }
                    state.finish_round(policy);
                    if ONCE {
                        state.remaining = 0;
                        return None;
                    }
                }
            }
        };
        let entry = domain.front(class.ready_lane())?;
        state.remaining -= 1;
        let advance = Advance {
            state,
            policy,
            stream: entry.key(),
            source: class,
            block: marker::PhantomData,
        };
        Some((entry, advance))
    }

    pub fn finish(mut self) -> (&'a mut Runtime<K, T, B, N>, Report) {
        self.state.finish_round(&mut self.runtime.policy);
        (self.runtime, self.state.report)
    }
}

impl<K> State<K> {
    fn finish_round(&mut self, policy: &mut Policy) {
        if let Some(activity) = self.activity.take() {
            policy.finish_round(self.first.unwrap_or(activity));
        }
        self.phase = Phase::Start;
    }
}

impl<K: manifold::raw::Key, B: Block> Advance<'_, K, B> {
    /// Records one already applied native turn after every resident loan ended.
    pub fn account(self, turn: super::ControlTurn<B>) {
        turn.account(self.policy);
        if matches!(turn.step, super::DataTurn::Complete) {
            self.completed(turn.activity);
        } else {
            self.record(turn.activity);
        }
    }

    pub fn class(&self) -> WorkClass {
        self.source
    }

    pub fn complete<T, const N: usize>(self, slot: Entry<'_, K, T, N>, activity: WorkClass) {
        slot.unlink::<true>();
        self.completed(activity);
    }

    pub fn completed(self, activity: WorkClass) {
        self.state.report.completed += 1;
        self.record(activity);
    }

    pub fn idle<T, const N: usize>(self, slot: Entry<'_, K, T, N>, activity: WorkClass) {
        slot.unlink::<false>();
        self.record(activity);
    }

    pub fn progress<T, const N: usize>(
        self,
        mut slot: Entry<'_, K, T, N>,
        next: WorkClass,
        activity: WorkClass,
    ) {
        slot.move_to_back(next.ready_lane());
        self.record(activity);
    }

    pub fn blocked<T, const N: usize>(
        self,
        mut slot: Entry<'_, K, T, N>,
        block: B,
        activity: WorkClass,
    ) {
        let wait = block.wait();
        if matches!((wait, activity), (Wait::Egress, WorkClass::Data)) {
            if slot.lane() != Some(Index::<N>::at::<1>()) {
                slot.move_to_back(Index::<N>::at::<1>());
            }
            self.policy.block_data();
        } else {
            slot.move_to_back(activity.blocked_lane(Some(wait)));
        }
        self.record(activity);
    }

    pub fn record(self, activity: WorkClass) {
        if matches!(self.source, WorkClass::Data) && self.state.tail == Some(self.stream) {
            self.state.tail = None;
        }
        self.state.activity = Some(activity);
        self.state.report.turns += 1;
    }
}
