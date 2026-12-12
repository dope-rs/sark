use std::{cell, marker};

use crate::manifold::{
    self,
    schedule::{Activation, Block, LANES, Slot, Wait, WorkClass, policy::Policy},
};

/// One admitted resident owner.
#[must_use = "an occupied entry retains its exclusive schedule borrow"]
pub struct Occupied<'a, K: manifold::raw::Key, T, B: Block, const N: usize = LANES> {
    slot: Slot<'a, K, T, N>,
    policy: &'a mut Policy,
    block: marker::PhantomData<cell::Cell<B>>,
}

impl<'a, K: manifold::raw::Key, T, B: Block, const N: usize> Occupied<'a, K, T, B, N> {
    pub(super) const fn new(
        slot: Slot<'a, K, T, N>,
        policy: &'a mut Policy,
    ) -> Self {
        Self {
            slot,
            policy,
            block: marker::PhantomData,
        }
    }

    pub fn into_inner(self) -> Slot<'a, K, T, N> {
        self.slot
    }

    pub fn key(&self) -> K {
        self.slot.key()
    }

    pub fn get_mut(&mut self) -> &mut T {
        self.slot.get_mut()
    }

    pub fn activate(&mut self, next: Activation<B>) {
        let Activation { blocked, class } = next;
        let wait = blocked.map(Block::wait);
        let lane = class.blocked_lane(wait);
        if self.slot.lane() != Some(lane) {
            self.slot.move_to_back(lane);
        }
        if matches!((class, wait), (WorkClass::Data, Some(Wait::Egress))) {
            self.policy.block_data();
        }
    }

    pub fn discard(self) {
        self.slot.retire();
    }

    pub fn wake_egress(&mut self) {
        self.slot.move_all(
            WorkClass::Control.blocked_lane(Some(Wait::Egress)),
            WorkClass::Control.ready_lane(),
        );
        self.policy.release_data();
    }
}
