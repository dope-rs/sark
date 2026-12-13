use lanes::entry;
use o3::{
    alloc,
    depot::{
        array::Index,
        capacity,
        map::{self, keyed::exact::phase},
        queue::indexed::lanes,
    },
};

use crate::manifold::{
    self,
    schedule::{Insert, LANES, Limit, Sealed, Slot},
};

type Entry<'a, K, T, const N: usize> =
    map::Entry<Slot<'a, K, T, N>, Slot<'a, K, T, N, phase::Vacant>>;

/// Fixed resident values and their one canonical queue membership.
pub struct Records<K: manifold::Key, T, const N: usize = LANES, L: Limit = (), S = ()> {
    pub(super) slots: lanes::Table<K, T, N, S>,
    pub(super) limit: L,
}

impl<K: manifold::Key, T, const N: usize, L: Limit> Records<K, T, N, L> {
    pub fn try_new(cap: map::Plan, limit: L) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: lanes::Table::try_new(cap)?,
            limit,
        })
    }
}

impl<K: manifold::Key, T, const N: usize, L: Limit, S> Records<K, T, N, L, S> {
    pub fn side(&self) -> &S {
        self.slots.as_ref()
    }

    pub fn capacity(&self) -> usize {
        self.slots.limit()
    }

    pub fn len(&self) -> usize {
        self.slots.len()
    }

    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    pub fn contains(&self, stream: K) -> bool {
        self.slots.get(stream).is_some()
    }

    pub fn values(&self) -> impl Iterator<Item = &T> {
        self.slots.values()
    }

    pub fn has_work(&self) -> bool {
        for lane in Index::<N>::iter().take(LANES) {
            if !self.is_vacant(lane) {
                return true;
            }
        }
        false
    }

    pub fn try_vacant(
        &mut self,
        stream: K,
    ) -> Result<Slot<'_, K, T, N, phase::Vacant>, L::Refusal<K>> {
        let usage = self.limit.usage(&self.slots);
        let vacant = self.slots.try_vacant(stream)?;
        L::check(usage, stream)?;
        Ok(vacant)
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

    pub fn is_vacant(&self, lane: Index<N>) -> bool {
        self.slots.is_vacant(lane)
    }

    pub fn get(&self, stream: K) -> Option<&T> {
        self.slots.get(stream)
    }

    pub fn get_mut(&mut self, stream: K) -> Option<&mut T> {
        self.occupied(stream).map(entry::raw::Slot::detach)
    }
}

impl<K: manifold::Key, T, const N: usize, S> Records<K, T, N, capacity::Count, S> {
    pub fn entry(&mut self, stream: K) -> Result<Entry<'_, K, T, N>, Insert<K>> {
        let usage = self.limit.usage(&self.slots);
        let entry = self.slots.entry(stream)?;
        if matches!(entry, map::Entry::Vacant(_)) {
            capacity::Count::check(usage, stream)?;
        }
        Ok(entry)
    }
}
