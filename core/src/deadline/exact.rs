use o3::depot::{capacity, heap, map};

use crate::{
    deadline::{self, sealed},
    manifold,
};

/// Specialized one-action book with the minimum resident footprint.
pub struct Exact<K: manifold::raw::Key, P: Copy + Ord> {
    heap: sealed::Tree<K, deadline::Scheduled<P>>,
}

impl<K: manifold::raw::Key, P: Copy + Ord> Exact<K, P> {
    pub fn try_new(capacity: capacity::Count) -> Result<Self, heap::Error> {
        Ok(Self {
            heap: sealed::Tree::try_new(capacity)?,
        })
    }
}

impl<K: manifold::raw::Key, P: Copy + Ord> deadline::Book<K, P> for Exact<K, P> {
    fn schedule(&mut self, key: K, item: deadline::Scheduled<P>) -> Result<(), deadline::Error<K>> {
        match self.heap.entry(key)? {
            map::Entry::Vacant(row) => row.insert(item),
            map::Entry::Occupied(row) if row.value() != item => {
                row.commit::<true>(Some(item));
            }
            map::Entry::Occupied(_) => {}
        }
        Ok(())
    }

    fn cancel(&mut self, key: K) -> deadline::Mutation {
        self.heap.cancel(key)
    }

    fn cancel_one(&mut self, key: K, action: deadline::Action) -> deadline::Mutation {
        match self.heap.entry(key) {
            Ok(map::Entry::Occupied(row)) if row.value().action == action => {
                row.commit::<false>(None)
            }
            _ => deadline::Mutation::Unchanged,
        }
    }

    fn peek(&self) -> Option<(K, deadline::Scheduled<P>)> {
        self.heap.first()
    }

    fn poll_due(&mut self, now: P) -> deadline::Poll<deadline::Expired<K, P>> {
        let Some((row, item)) = self.heap.due(now) else {
            return deadline::Poll::Idle;
        };
        let key = row.key();
        row.commit::<false>(None);
        deadline::Poll::Expired(deadline::Expired {
            key,
            scheduled: item,
        })
    }

    fn len(&self) -> usize {
        self.heap.len()
    }
}
