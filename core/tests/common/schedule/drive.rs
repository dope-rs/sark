use std::num::NonZero;

use o3::depot::arena::slab::key;
use sark_core::manifold::schedule;

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Block {}

impl schedule::Block for Block {
    fn wait(self) -> schedule::Wait {
        match self {}
    }
}

pub struct Driver {
    pub remaining: usize,
    pub probes: usize,
}

impl schedule::Driver<usize> for Driver {
    type Key = key::Handle;
    type Block = Block;
    type Permit = NonZero<usize>;

    fn permit(&mut self) -> Option<NonZero<usize>> {
        self.probes += 1;
        self.remaining = self.remaining.checked_sub(1)?;
        Some(NonZero::<usize>::MIN)
    }

    fn turn(
        &mut self,
        permit: NonZero<usize>,
        mut slot: schedule::Entry<'_, Self::Key, usize>,
        class: schedule::WorkClass,
    ) -> schedule::ControlTurn<Block> {
        match class {
            schedule::WorkClass::Control => {
        *slot.get_mut() += permit.get();
        schedule::ControlTurn::progress(schedule::WorkClass::Control).apply(slot)
    
            }
            schedule::WorkClass::Data => {
        *slot.get_mut() += permit.get();
        schedule::ControlTurn::fused(
            schedule::Turn::Progress,
            schedule::WorkClass::Data,
        ).apply(slot)
    
            }
        }
    }


}
