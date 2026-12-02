use std::{cell, marker, ops};

use o3::{
    alloc,
    depot::{array::Index, capacity},
};

use crate::manifold::{
    self,
    schedule::{
        Activation, Block, InsertResult, LANES, Occupied, Records, Vacant, Wake, drive::Round,
        policy::Policy,
    },
};

/// Bounded scheduling driver over one canonical resident queue domain.
pub struct Runtime<K: manifold::raw::Key, T, B: Block, const N: usize = LANES> {
    pub(super) records: Records<K, T, N>,
    pub(super) policy: Policy,
    block: marker::PhantomData<cell::Cell<B>>,
}

impl<K: manifold::raw::Key, T, B: Block, const N: usize> Runtime<K, T, B, N> {
    pub fn try_bounded(cap: capacity::Count, limit: capacity::Count) -> Result<Self, alloc::Error> {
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
        !self.records.slots.is_vacant(Index::<N>::at::<0>())
            || (!self.policy.is_blocked() && !self.records.slots.is_vacant(Index::<N>::at::<1>()))
    }

    /// Admits one resident owner and retains its exact queue membership.
    pub fn entry(&mut self, stream: K) -> Option<Occupied<'_, K, T, B, N>> {
        Some(Occupied::new(
            self.records.slots.entry(stream)?,
            &mut self.policy,
        ))
    }

    pub fn entry_at_mut(&mut self, index: usize) -> Option<Occupied<'_, K, T, B, N>> {
        Some(Occupied::new(
            self.records.slots.entry_at_mut(index)?,
            &mut self.policy,
        ))
    }

    pub fn select(
        &mut self,
        stream: K,
    ) -> Result<
        ops::ControlFlow<Occupied<'_, K, T, B, N>, Vacant<'_, K, T, B, N>>,
        super::Insert<K, ()>,
    > {
        let used = self.records.len();
        let limit = self.records.limit.get();
        match self.records.slots.select(stream) {
            Ok(ops::ControlFlow::Break(slot)) => Ok(ops::ControlFlow::Break(Occupied::new(
                slot,
                &mut self.policy,
            ))),
            Ok(ops::ControlFlow::Continue(slot)) => {
                if used == limit {
                    return Err(super::Insert::Full {
                        stream,
                        value: (),
                        used,
                        limit,
                    });
                }
                Ok(ops::ControlFlow::Continue(Vacant::new(
                    slot,
                    &mut self.policy,
                )))
            }
            Err(error) => Err(super::Insert::from_direct(error, ())),
        }
    }

    pub fn try_insert(&mut self, stream: K, value: T, next: Activation<B>) -> InsertResult<K, T> {
        let (vacant, value) = self.records.try_vacant(stream, value)?;
        let entry = vacant.insert(value);
        Occupied::new(entry, &mut self.policy).activate(next);
        Ok(())
    }

    pub fn try_vacant(
        &mut self,
        stream: K,
    ) -> Result<Vacant<'_, K, T, B, N>, super::Insert<K, ()>> {
        let (slot, ()) = self.records.try_vacant(stream, ())?;
        Ok(Vacant::new(slot, &mut self.policy))
    }

    pub fn wake(&mut self, wake: Wake<K>) -> usize {
        match wake {
            Wake::Connection => {
                self.records
                    .slots
                    .move_all(Index::<N>::at::<5>(), Index::<N>::at::<0>())
                    + self
                        .records
                        .slots
                        .move_all(Index::<N>::at::<2>(), Index::<N>::at::<1>())
            }
            Wake::Stream(stream) => {
                let mut entry = match self.records.slots.entry(stream) {
                    Some(entry) => entry,
                    None => return 0,
                };
                let next = match entry.lane() {
                    Some(lane) if lane == Index::<N>::at::<6>() => Index::<N>::at::<0>(),
                    Some(lane) if lane == Index::<N>::at::<3>() => Index::<N>::at::<1>(),
                    _ => return 0,
                };
                entry.move_to_back(next);
                1
            }
        }
    }

    pub fn wake_egress(&mut self) {
        self.records
            .slots
            .move_all(Index::<N>::at::<4>(), Index::<N>::at::<0>());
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
            self.records.slots.front(Index::<N>::at::<1>())?,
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
