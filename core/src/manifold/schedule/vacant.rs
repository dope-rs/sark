use std::{cell, marker, ptr::NonNull};

use o3::depot::queue::indexed::lanes::entry;

use crate::manifold::{
    self,
    schedule::{Block, LANES, Occupied, Vacancy, WorkClass, policy::Policy},
};

#[must_use]
pub struct Vacant<'a, K: manifold::raw::Key, T, B: Block, const N: usize = LANES> {
    slot: entry::raw::Slot<'a, K, T, N, false>,
    policy: &'a mut Policy,
    block: marker::PhantomData<cell::Cell<B>>,
}

impl<'a, K: manifold::raw::Key, T, B: Block, const N: usize> Vacant<'a, K, T, B, N> {
    pub(super) const fn new(slot: entry::raw::Slot<'a, K, T, N, false>, policy: &'a mut Policy) -> Self {
        Self {
            slot,
            policy,
            block: marker::PhantomData,
        }
    }

    pub fn into_inner(self) -> Vacancy<'a, K, T, N> {
        self.slot
    }

    pub fn as_mut_ptr(&mut self) -> NonNull<T> {
        self.slot.as_mut_ptr()
    }

    /// # Safety
    /// The original vacant value is completely initialized.
    pub unsafe fn assume_init(self, ready: Option<WorkClass>) -> Occupied<'a, K, T, B, N> {
        // SAFETY: the caller initialized this exact unpublished value.
        let mut slot = unsafe { self.slot.assume_init() };
        if let Some(class) = ready {
            slot.move_to_back(class.ready_lane());
        }
        Occupied::new(slot, self.policy)
    }

    /// Stores an admitted owner with its initial runnable class.
    pub fn store(mut self, value: T, ready: Option<WorkClass>) -> Occupied<'a, K, T, B, N> {
        // SAFETY: this vacancy exclusively owns the uninitialized value.
        unsafe {
            self.as_mut_ptr().as_ptr().write(value);
            self.assume_init(ready)
        }
    }

    pub fn insert(self, value: T, blocked: Option<B>) {
        self.slot
            .insert(value)
            .move_to_back(WorkClass::Control.blocked_lane(blocked.map(Block::wait)));
    }
}
