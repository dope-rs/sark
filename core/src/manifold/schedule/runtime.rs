use std::{cell, marker, ops};

use o3::{
    alloc,
    depot::{
        capacity::Count,
        map,
        queue::{
            indexed::lanes::{self, Position},
            pool,
        },
    },
};

use crate::manifold::{
    self,
    schedule::{
        Block, LANES, Records, Wait, Wake, WorkClass, drive::Round, policy::Policy, seat::Occupied,
    },
};

type Paired<'a, K, T, B, const N: usize, S> = (Occupied<'a, K, T, B, N>, Position<'a, S>);

/// Bounded scheduling driver over one canonical resident queue domain.
pub struct Runtime<K: manifold::Key, T, B: Block, const N: usize = LANES, S = ()> {
    pub(super) records: Records<K, T, N, (), S>,
    pub(super) policy: Policy,
    block: marker::PhantomData<cell::Cell<B>>,
}

pub(super) fn bind<K: manifold::Key, T, B: Block, const N: usize, S>(
    slots: lanes::Table<K, T, N, S>,
    policy: Policy,
) -> Runtime<K, T, B, N, S> {
    Runtime {
        records: Records { slots, limit: () },
        policy,
        block: marker::PhantomData,
    }
}

impl<K: manifold::Key, T, B: Block, const N: usize> Runtime<K, T, B, N> {
    pub fn try_new(cap: map::Plan) -> Result<Self, alloc::Error> {
        Ok(bind(lanes::Table::try_new(cap)?, Policy::default()))
    }

    pub fn try_lanes<U>(
        self,
        slots: Count,
    ) -> Result<Runtime<K, T, B, N, pool::Lanes<U>>, alloc::Error> {
        Ok(bind(self.records.slots.try_lanes(slots)?, self.policy))
    }
}

impl<K: manifold::Key, T, B: Block, const N: usize, S> Runtime<K, T, B, N, S> {
    /// The direct operation already published only its remaining resident work.
    pub fn account(&mut self, turn: super::ControlTurn<B>) {
        turn.account(&mut self.policy);
    }

    pub fn progress(&self, egress: super::Egress) -> super::Quiescence {
        if !self.records.is_empty()
            || (egress == super::Egress::Released && self.policy.is_blocked())
        {
            super::Quiescence::Busy
        } else {
            super::Quiescence::Quiet
        }
    }

    pub fn has_runnable(&self) -> bool {
        !self
            .records
            .slots
            .is_vacant(WorkClass::Control.ready_lane())
            || (!self.policy.is_blocked()
                && !self.records.slots.is_vacant(WorkClass::Data.ready_lane()))
    }

    /// Admits one resident owner and retains its exact queue membership.
    pub fn entry(&mut self, stream: K) -> Option<Occupied<'_, K, T, B, N>> {
        Some(self.paired_entry(stream)?.0)
    }

    pub fn paired_entry(&mut self, stream: K) -> Option<Paired<'_, K, T, B, N, S>> {
        let (slot, position) = Position::occupied(&mut self.records.slots, stream)?;
        Some((Occupied::new(slot, &mut self.policy), position))
    }

    pub fn scan(
        &mut self,
        indices: impl Iterator<Item = usize>,
    ) -> Option<Occupied<'_, K, T, B, N>> {
        Some(self.paired_scan(indices)?.0)
    }

    pub fn paired_scan(
        &mut self,
        indices: impl Iterator<Item = usize>,
    ) -> Option<Paired<'_, K, T, B, N, S>> {
        let (slot, position) = Position::scan(&mut self.records.slots, indices)?;
        Some((Occupied::new(slot, &mut self.policy), position))
    }

    pub fn wake(&mut self, wake: Wake<K>) -> usize {
        match wake {
            Wake::Connection => {
                self.release(WorkClass::Control, Wait::Connection)
                    + self.release(WorkClass::Data, Wait::Connection)
            }
            Wake::Stream(stream) => {
                let mut entry = match self.records.occupied(stream) {
                    Some(entry) => entry,
                    None => return 0,
                };
                let stream = Some(Wait::Stream);
                let next = match entry.lane() {
                    Some(lane) if lane == WorkClass::Control.blocked_lane(stream) => {
                        WorkClass::Control.ready_lane()
                    }
                    Some(lane) if lane == WorkClass::Data.blocked_lane(stream) => {
                        WorkClass::Data.ready_lane()
                    }
                    _ => return 0,
                };
                entry.move_to_back(next);
                1
            }
        }
    }

    fn release(&mut self, class: WorkClass, wait: Wait) -> usize {
        self.records
            .slots
            .move_all(class.blocked_lane(Some(wait)), class.ready_lane())
    }

    pub fn wake_egress(&mut self) {
        self.release(WorkClass::Control, Wait::Egress);
        self.policy.release_data();
    }

    pub fn clear(&mut self) {
        self.records.slots.clear();
        self.policy.reset();
    }

    pub fn round<const ONCE: bool>(&mut self) -> Round<'_, K, T, B, N, ONCE, S> {
        Round::new(self)
    }

    pub fn paired_data(&mut self) -> Option<Paired<'_, K, T, B, N, S>> {
        if self.policy.is_blocked() {
            return None;
        }
        let (slot, position) =
            Position::front(&mut self.records.slots, WorkClass::Data.ready_lane())?;
        Some((Occupied::new(slot, &mut self.policy), position))
    }
}

impl<K: manifold::Key, T, B: Block, const N: usize, S> ops::Deref for Runtime<K, T, B, N, S> {
    type Target = Records<K, T, N, (), S>;

    fn deref(&self) -> &Self::Target {
        &self.records
    }
}

impl<K: manifold::Key, T, B: Block, const N: usize, S> ops::DerefMut for Runtime<K, T, B, N, S> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.records
    }
}
