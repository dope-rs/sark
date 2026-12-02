use o3::depot::{capacity, heap};

use crate::{deadline, manifold};

/// Specialized one-action book with the minimum resident footprint.
pub struct Exact<K: manifold::raw::Key, P: Copy + Ord> {
    heap: deadline::Heap<K, deadline::Scheduled<P>>,
}

impl<K: manifold::raw::Key, P: Copy + Ord> Exact<K, P> {
    pub fn try_new(capacity: capacity::Count) -> Result<Self, heap::Error> {
        Ok(Self {
            heap: heap::raw::Capacity::try_new(capacity)?.allocate()?,
        })
    }
}

impl<K: manifold::raw::Key, P: Copy + Ord> deadline::Book<K, P> for Exact<K, P> {
    fn schedule(&mut self, key: K, item: deadline::Scheduled<P>) -> Result<(), deadline::Error<K>> {
        let position = deadline::position(&self.heap, key)?;
        if position == u32::MAX {
            // SAFETY: this absent physical identity leaves one spare dense position.
            unsafe { heap::raw::Source::append(&mut self.heap, (key, item)) };
        } else {
            // SAFETY: the same exclusive book retains the resolved initialized position.
            if unsafe { self.heap.heap_value(position as usize) }.1 != item {
                // SAFETY: the replacement preserves the exact member's full identity.
                unsafe {
                    heap::raw::Source::replace::<true>(
                        &mut self.heap,
                        position as usize,
                        (key, item),
                    )
                };
            }
        }
        Ok(())
    }

    fn cancel(&mut self, key: K) -> deadline::Mutation {
        let Ok(position) = deadline::position(&self.heap, key) else {
            return deadline::Mutation::Unchanged;
        };
        if position == u32::MAX {
            return deadline::Mutation::Unchanged;
        }
        // SAFETY: the exact key still owns this initialized reverse-map member.
        unsafe { heap::raw::Source::remove(&mut self.heap, position as usize) };
        deadline::Mutation::at(position as usize)
    }

    fn cancel_one(&mut self, key: K, action: deadline::Action) -> deadline::Mutation {
        let Ok(position) = deadline::position(&self.heap, key) else {
            return deadline::Mutation::Unchanged;
        };
        if position == u32::MAX {
            return deadline::Mutation::Unchanged;
        }
        // SAFETY: the resolved position remains initialized under this book loan.
        if unsafe { self.heap.heap_value(position as usize) }.1.action != action {
            return deadline::Mutation::Unchanged;
        }
        // SAFETY: this original resolved member is removed exactly once.
        unsafe { heap::raw::Source::remove(&mut self.heap, position as usize) };
        deadline::Mutation::at(position as usize)
    }

    fn peek(&self) -> Option<(K, deadline::Scheduled<P>)> {
        // SAFETY: this owner preserves the initialized heap prefix between calls.
        unsafe { self.heap.heap_first() }.copied()
    }

    fn poll_due(&mut self, now: P) -> deadline::Poll<deadline::Expired<K, P>> {
        // SAFETY: the exclusive book retains its initialized minimum.
        let Some(entry) = (unsafe { self.heap.heap_first() }) else {
            return deadline::Poll::Idle;
        };
        if entry.1.at > now {
            return deadline::Poll::Idle;
        }
        // SAFETY: the observed due root remains the same member under this loan.
        let (key, scheduled) = unsafe { heap::raw::Source::remove(&mut self.heap, 0) };
        deadline::Poll::Expired(deadline::Expired { key, scheduled })
    }

    fn len(&self) -> usize {
        heap::raw::Source::len(&self.heap) as usize
    }
}
