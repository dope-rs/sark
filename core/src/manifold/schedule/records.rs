use o3::{
    alloc,
    depot::{
        array::Index,
        capacity,
        map::{
            self,
            keyed::exact::{self, phase},
        },
        queue::indexed::lanes,
    },
};
use std::ops::Deref;

use crate::manifold::{
    self,
    schedule::{Insert, LANES, Slot},
};

type Entry<'a, K, T, const N: usize> =
    map::Entry<Slot<'a, K, T, N>, Slot<'a, K, T, N, phase::Vacant>>;

/// Fixed resident values and their one canonical queue membership.
pub struct Records<K: manifold::Key, T, const N: usize = LANES, L = (), S = ()> {
    pub(super) slots: lanes::Table<K, T, N, S>,
    pub(super) limit: L,
}

impl<K: manifold::Key, T, const N: usize, L, S> Deref for Records<K, T, N, L, S> {
    type Target = lanes::Table<K, T, N, S>;

    fn deref(&self) -> &Self::Target {
        &self.slots
    }
}

impl<K: manifold::Key, T, const N: usize, L, S> Records<K, T, N, L, S> {
    pub fn side(&self) -> &S {
        self.slots.as_ref()
    }

    pub fn capacity(&self) -> usize {
        self.slots.limit()
    }

    pub fn contains(&self, stream: K) -> bool {
        self.slots.get(stream).is_some()
    }

    pub fn has_work(&self) -> bool {
        for lane in Index::<N>::iter().take(LANES) {
            if !self.is_vacant(lane) {
                return true;
            }
        }
        false
    }

    pub fn occupied(&mut self, stream: K) -> Option<Slot<'_, K, T, N>> {
        self.slots.occupied(stream)
    }

    pub fn scan(&mut self, indices: impl Iterator<Item = usize>) -> Option<Slot<'_, K, T, N>> {
        self.slots.scan(indices)
    }

    pub fn front(&mut self, lane: Index<N>) -> Option<Slot<'_, K, T, N>> {
        self.slots.front(lane)
    }
}

impl<K: manifold::Key, T, const N: usize, S> Records<K, T, N, (), S> {
    pub fn try_vacant(
        &mut self,
        stream: K,
    ) -> Result<Slot<'_, K, T, N, phase::Vacant>, exact::Refusal<K>> {
        self.slots.try_vacant(stream)
    }
}

impl<K: manifold::Key, T, const N: usize> Records<K, T, N, capacity::Count> {
    pub fn try_new(cap: map::Plan, limit: capacity::Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: lanes::Table::try_new(cap)?,
            limit,
        })
    }

    pub fn entry(&mut self, stream: K) -> Result<Entry<'_, K, T, N>, Insert<K>> {
        let used = self.slots.len();
        let entry = self.slots.entry(stream)?;
        let limit = self.limit.get();
        if matches!(entry, map::Entry::Vacant(_)) && used == limit {
            return Err(Insert::Full {
                stream,
                used,
                limit,
            });
        }
        Ok(entry)
    }
}
