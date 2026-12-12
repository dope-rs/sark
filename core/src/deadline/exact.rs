use o3::depot::{
    capacity,
    heap::{self, keyed},
    map,
};

use crate::{deadline, manifold};

/// Specialized one-action book with the minimum resident footprint.
pub struct Exact<K: manifold::raw::Key, P: Copy + Ord> {
    heap: keyed::raw::Table<K, deadline::Scheduled<P>>,
}

impl<K: manifold::raw::Key, P: Copy + Ord> Exact<K, P> {
    pub fn try_new(capacity: capacity::Count) -> Result<Self, heap::Error> {
        Ok(Self {
            heap: keyed::raw::Table::try_new(capacity)?,
        })
    }

    pub fn due(&mut self, now: P) -> Option<deadline::Due<'_, K, P>> {
        let head = self.heap.minimum()?;
        (head.priority().at <= now).then_some(deadline::Due(head))
    }
}

impl<K: manifold::raw::Key, P: Copy + Ord> deadline::Book<K, P> for Exact<K, P> {
    fn schedule(&mut self, key: K, item: deadline::Scheduled<P>) -> Result<(), keyed::Error<K>> {
        match self.heap.try_entry(key)? {
            map::Entry::Vacant(row) => {
                row.insert(item);
            }
            map::Entry::Occupied(row) => {
                row.replace(item);
            }
        }
        Ok(())
    }

    fn cancel(&mut self, key: K) -> deadline::Mutation {
        deadline::Mutation::cancel(&mut self.heap, key)
    }

    fn cancel_one(&mut self, key: K, action: deadline::Action) -> deadline::Mutation {
        match self.heap.try_entry(key) {
            Ok(map::Entry::Occupied(row)) if row.value().action == action => {
                deadline::Mutation::changed(row.remove() == 0)
            }
            _ => deadline::Mutation::Unchanged,
        }
    }

    fn peek(&self) -> Option<(K, deadline::Scheduled<P>)> {
        self.heap.first()
    }

    fn poll_due(&mut self, now: P) -> deadline::Poll<deadline::Expired<K, P>> {
        match self.due(now) {
            Some(due) => deadline::Poll::Expired(due.remove()),
            None => deadline::Poll::Idle,
        }
    }

    fn len(&self) -> usize {
        self.heap.len()
    }

    fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }
}
