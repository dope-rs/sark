use std::{cell, marker, ops};

use o3::{
    alloc,
    depot::{capacity, map::{self, keyed::exact::phase}, queue::indexed::lanes::entry},
};

use crate::manifold::{
    self,
    schedule::{
        Block, Insert, LANES, Occupied, Records, Wait, Wake, WorkClass, drive::Round,
        policy::Policy,
    },
};

type Selected<'a, K, T, B, const N: usize> = ops::ControlFlow<
    (Occupied<'a, K, T, B, N>, bool),
    entry::raw::Slot<'a, K, T, N, phase::Vacant>,
>;

/// Bounded scheduling driver over one canonical resident queue domain.
pub struct Runtime<K: manifold::raw::Key, T, B: Block, const N: usize = LANES> {
    pub(super) records: Records<K, T, N>,
    pub(super) policy: Policy,
    block: marker::PhantomData<cell::Cell<B>>,
}

impl<K: manifold::raw::Key, T, B: Block, const N: usize> Runtime<K, T, B, N> {
    pub fn try_bounded(cap: map::Plan, limit: capacity::Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            records: Records::try_new(cap, limit)?,
            policy: Policy::default(),
            block: marker::PhantomData,
        })
    }

    /// The direct operation already published only its remaining resident work.
    pub fn account(&mut self, turn: super::ControlTurn<B>) {
        turn.account(&mut self.policy);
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
        Some(Occupied::new(
            self.records.slots.occupied(stream)?,
            &mut self.policy,
        ))
    }

    pub fn entry_at_mut(&mut self, index: usize) -> Option<Occupied<'_, K, T, B, N>> {
        Some(Occupied::new(
            self.records.slots.at(index)?,
            &mut self.policy,
        ))
    }

    /// Retains the selected row and reports whether an occupied selection is at the limit.
    pub fn select(&mut self, stream: K) -> Result<Selected<'_, K, T, B, N>, Insert<K, ()>> {
        let used = self.records.len();
        let limit = self.records.limit.get();
        match self.records.slots.entry(stream) {
            Ok(map::Entry::Occupied(slot)) => Ok(ops::ControlFlow::Break((
                Occupied::new(slot, &mut self.policy),
                used == limit,
            ))),
            Ok(map::Entry::Vacant(slot)) => {
                if used == limit {
                    return Err(Insert::Full {
                        stream,
                        value: (),
                        used,
                        limit,
                    });
                }
                Ok(ops::ControlFlow::Continue(slot))
            }
            Err(error) => Err(Insert::refused(error, ())),
        }
    }

    pub fn try_vacant(
        &mut self,
        stream: K,
    ) -> Result<entry::raw::Slot<'_, K, T, N, phase::Vacant>, Insert<K, ()>> {
        let (slot, ()) = self.records.try_vacant(stream, ())?;
        Ok(slot)
    }

    pub fn wake(&mut self, wake: Wake<K>) -> usize {
        match wake {
            Wake::Connection => {
                self.release(WorkClass::Control, Wait::Connection)
                    + self.release(WorkClass::Data, Wait::Connection)
            }
            Wake::Stream(stream) => {
                let mut entry = match self.records.slots.occupied(stream) {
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

    pub fn round<const ONCE: bool>(&mut self) -> Round<'_, K, T, B, N, ONCE> {
        Round::new(self)
    }

    pub fn front_data(&mut self) -> Option<Occupied<'_, K, T, B, N>> {
        if self.policy.is_blocked() {
            return None;
        }
        Some(Occupied::new(
            self.records.slots.front(WorkClass::Data.ready_lane())?,
            &mut self.policy,
        ))
    }
}

impl<K: manifold::raw::Key, T, B: Block, const N: usize> ops::Deref for Runtime<K, T, B, N> {
    type Target = Records<K, T, N>;

    fn deref(&self) -> &Self::Target {
        &self.records
    }
}

impl<K: manifold::raw::Key, T, B: Block, const N: usize> ops::DerefMut for Runtime<K, T, B, N> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.records
    }
}
