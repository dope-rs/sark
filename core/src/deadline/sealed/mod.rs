use std::ptr::NonNull;

use o3::{
    alloc, depot,
    depot::{capacity, heap, map},
};

use crate::{deadline, manifold};

mod row;
use row::Row;

type Block<K, V, R, X> =
    alloc::raw::Block<heap::raw::Capacity<(K, V), u32, R, capacity::Count, true>, u32, X>;

pub(super) struct Tree<K: manifold::raw::Key, V, R = (), X = ()> {
    block: Block<K, V, R, X>,
}

pub(super) type Resident<K, V, R> = Tree<K, V, R, NonNull<R>>;
type Entry<'a, K, V, R, X> = map::Entry<Row<'a, K, V, R, X, usize>, Row<'a, K, V, R, X, ()>>;
type Due<'a, K, V, R, X> = (Row<'a, K, V, R, X, usize>, V);

impl<K: manifold::raw::Key, V> Tree<K, V> {
    pub(super) fn try_new(capacity: capacity::Count) -> Result<Self, heap::Error> {
        Ok(Self {
            block: heap::raw::Capacity::try_new(capacity)?.allocate()?,
        })
    }
}

impl<K: manifold::raw::Key, V, R: Copy> Resident<K, V, R> {
    pub(super) fn repeat(capacity: capacity::Count, value: R) -> Result<Self, heap::Error> {
        Ok(Self {
            block: heap::raw::Capacity::try_new(capacity)?.repeat(value)?,
        })
    }
}

impl<K: manifold::raw::Key, V: Copy + Ord, R, X> Tree<K, V, R, X> {
    pub(super) fn entry(&mut self, key: K) -> Result<Entry<'_, K, V, R, X>, deadline::Error<K>> {
        let reverse = self.block.tail();
        let Some(&index) = reverse.get(depot::raw::Address::index(key)) else {
            return Err(deadline::Error::OutOfRange {
                key,
                capacity: reverse.len(),
            });
        };
        if index == u32::MAX {
            return Ok(map::Entry::Vacant(Row {
                block: &mut self.block,
                key,
                index: (),
            }));
        }
        let index = index as usize;
        // SAFETY: the reverse plane identifies a member of this tree's dense prefix.
        let current = unsafe { self.block.heap_value(index) }.0;
        if current != key {
            return Err(deadline::Error::Conflict {
                requested: key,
                current,
            });
        }
        Ok(map::Entry::Occupied(Row {
            block: &mut self.block,
            key,
            index,
        }))
    }

    pub(super) fn cancel(&mut self, key: K) -> deadline::Mutation {
        match self.entry(key) {
            Ok(map::Entry::Occupied(row)) => row.commit::<false>(None),
            _ => deadline::Mutation::Unchanged,
        }
    }

    pub(super) fn first(&self) -> Option<(K, V)> {
        // SAFETY: only Row mutations change this tree's initialized prefix.
        unsafe { self.block.heap_first() }.copied()
    }

    pub(super) fn len(&self) -> usize {
        heap::raw::Source::len(&self.block) as usize
    }
}

impl<K: manifold::raw::Key, P: Copy + Ord, W: Copy + Ord, R, X>
    Tree<K, deadline::Scheduled<P, W>, R, X>
{
    pub(super) fn due(&mut self, now: P) -> Option<Due<'_, K, deadline::Scheduled<P, W>, R, X>> {
        let (key, item) = self.first()?;
        if item.at > now {
            return None;
        }
        Some((
            Row {
                block: &mut self.block,
                key,
                index: 0,
            },
            item,
        ))
    }
}
