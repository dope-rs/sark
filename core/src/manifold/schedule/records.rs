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
    schedule::{Insert, LANES, Slot},
};

type Vacant<'a, K, T, const N: usize, I> = (Slot<'a, K, T, N, phase::Vacant>, I);

/// Fixed resident values and their one canonical queue membership.
pub struct Records<K: manifold::raw::Key, T, const N: usize = LANES> {
    pub(super) slots: lanes::Table<K, T, N>,
    pub(super) limit: capacity::Count,
}

impl<K: manifold::raw::Key, T, const N: usize> Records<K, T, N> {
    pub(super) fn try_new(
        cap: map::Plan,
        limit: capacity::Count,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: lanes::Table::try_new(cap)?,
            limit: limit.min(cap.capacity()),
        })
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
        Index::<LANES>::iter().any(|lane| !self.slots.is_vacant(lane.widen()))
    }

    pub fn try_vacant<I>(
        &mut self,
        stream: K,
        value: I,
    ) -> Result<Vacant<'_, K, T, N, I>, Insert<K, I>> {
        let used = self.slots.len();
        let limit = self.limit.get();
        let vacant = match self.slots.try_vacant(stream) {
            Ok(vacant) => vacant,
            Err(error) => return Err(Insert::refused(error, value)),
        };
        if used == limit {
            return Err(Insert::Full {
                stream,
                value,
                used,
                limit,
            });
        }
        Ok((vacant, value))
    }

    pub fn front(
        &mut self,
        lane: Index<N>,
    ) -> Option<Slot<'_, K, T, N>> {
        self.slots.front(lane)
    }

    pub fn is_vacant(&self, lane: Index<N>) -> bool {
        self.slots.is_vacant(lane)
    }

    pub fn get(&self, stream: K) -> Option<&T> {
        self.slots.get(stream)
    }

    pub fn get_mut(&mut self, stream: K) -> Option<&mut T> {
        self.slots.occupied(stream).map(entry::raw::Slot::detach)
    }

    pub fn remove(&mut self, stream: K) -> Option<T> {
        self.slots.occupied(stream).map(entry::raw::Slot::remove)
    }
}
