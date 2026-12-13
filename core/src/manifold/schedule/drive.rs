use crate::manifold::{
    self,
    schedule::{Block, Limit, Report, Runtime, Slot, WorkClass, policy::Policy},
};
use core::{cell, marker};
use o3::depot::queue::indexed::lanes::Position;

type Paired<'a, K, T, B, const N: usize, S> =
    (Slot<'a, K, T, N>, Advance<'a, K, B>, Position<'a, S>);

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

pub struct Round<
    'a,
    K: manifold::Key,
    T,
    B: Block,
    const N: usize,
    const ONCE: bool,
    L: Limit = (),
    S = (),
> {
    runtime: &'a mut Runtime<K, T, B, N, L, S>,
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

impl<'a, K: manifold::Key, T, B: Block, const N: usize, const ONCE: bool, L: Limit, S>
    Round<'a, K, T, B, N, ONCE, L, S>
{
    pub(super) fn new(runtime: &'a mut Runtime<K, T, B, N, L, S>) -> Self {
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

    pub fn next_entry(&mut self) -> Option<(Slot<'_, K, T, N>, Advance<'_, K, B>)> {
        let (slot, advance, _) = self.next_paired()?;
        Some((slot, advance))
    }

    pub fn next_paired(&mut self) -> Option<Paired<'_, K, T, B, N, S>> {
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
                        domain.back(WorkClass::Data.ready_lane())
                    };
                    let control = !domain.is_vacant(WorkClass::Control.ready_lane());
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
        let (entry, position) = Position::front(domain, class.ready_lane())?;
        state.remaining -= 1;
        let advance = Advance {
            state,
            policy,
            stream: entry.key(),
            source: class,
            block: marker::PhantomData,
        };
        Some((entry, advance, position))
    }

    pub fn finish(mut self) -> (&'a mut Runtime<K, T, B, N, L, S>, Report) {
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

impl<K: manifold::Key, B: Block> Advance<'_, K, B> {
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

    pub fn complete<T, const N: usize>(self, slot: Slot<'_, K, T, N>, activity: WorkClass) {
        slot.retire();
        self.completed(activity);
    }

    pub fn completed(self, activity: WorkClass) {
        self.state.report.completed += 1;
        self.record(activity);
    }

    pub fn idle<T, const N: usize>(self, mut slot: Slot<'_, K, T, N>, activity: WorkClass) {
        slot.idle();
        self.record(activity);
    }

    pub fn progress<T, const N: usize>(
        self,
        mut slot: Slot<'_, K, T, N>,
        next: WorkClass,
        activity: WorkClass,
    ) {
        slot.move_to_back(next.ready_lane());
        self.record(activity);
    }

    pub fn blocked<T, const N: usize>(
        self,
        mut slot: Slot<'_, K, T, N>,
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
