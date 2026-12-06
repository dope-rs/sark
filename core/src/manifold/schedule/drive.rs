use crate::manifold::{
    self,
    schedule::{Block, Report, Runtime, WorkClass, policy::Policy},
};
use core::{cell, marker};
use o3::depot::{array::Index, queue::indexed::lanes::entry};

enum Phase {
    Start,
    Control,
    Data,
}

struct State<K> {
    report: Report,
    remaining: usize,
    tail: Option<K>,
    first: Option<WorkClass>,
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
        let budget = runtime.len();
        Self {
            runtime,
            state: State {
                remaining: budget,
                report: Report::default(),
                tail: None,
                first: None,
                activity: None,
                phase: Phase::Start,
            },
        }
    }

    pub fn next_entry(
        &mut self,
    ) -> Option<(entry::raw::Slot<'_, K, T, N, true>, Advance<'_, K, B>)> {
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
                    let control = !domain.is_vacant(Index::at::<0>());
                    let data = state.tail.is_some();
                    if !control && !data {
                        return None;
                    }
                    let use_data = data && (!control || policy.is_data_next());
                    let first = if use_data {
                        WorkClass::Data
                    } else {
                        WorkClass::Control
                    };
                    state.first = (control && data).then_some(first);
                    state.phase = if control && use_data {
                        Phase::Control
                    } else {
                        Phase::Data
                    };
                    break first;
                }
                Phase::Control => {
                    state.phase = Phase::Data;
                    break WorkClass::Control;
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

    pub fn complete<T, const N: usize>(
        self,
        slot: entry::raw::Slot<'_, K, T, N, true>,
        activity: WorkClass,
    ) {
        slot.unlink::<true>();
        self.completed(activity);
    }

    pub fn completed(self, activity: WorkClass) {
        self.state.report.completed += 1;
        self.record(activity);
    }

    pub fn idle<T, const N: usize>(
        self,
        slot: entry::raw::Slot<'_, K, T, N, true>,
        activity: WorkClass,
    ) {
        slot.unlink::<false>();
        self.record(activity);
    }

    pub fn progress<T, const N: usize>(
        self,
        mut slot: entry::raw::Slot<'_, K, T, N, true>,
        next: WorkClass,
        activity: WorkClass,
    ) {
        slot.move_to_back(next.ready_lane());
        self.record(activity);
    }

    pub fn blocked<T, const N: usize>(
        self,
        mut slot: entry::raw::Slot<'_, K, T, N, true>,
        block: B,
        activity: WorkClass,
    ) {
        if activity.park(&mut slot, block.wait()) == WorkClass::Data.ready_lane() {
            self.policy.block_data();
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
