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

impl Driver {

    pub fn drive(
        &mut self, run: &mut schedule::Runtime<key::Handle, usize, Block>,
    ) -> schedule::Report {
        let mut round = run.round::<false>();
        while let Some((entry, advance)) = round.next() {
            let Some(permit) = self.permit() else { break; };
            let class = advance.class();
            advance.record(self.turn(permit, entry, class));
        }
        round.finish().1
    }
    fn permit(&mut self) -> Option<NonZero<usize>> {
        self.probes += 1;
        self.remaining = self.remaining.checked_sub(1)?;
        Some(NonZero::<usize>::MIN)
    }

    fn turn(
        &mut self,
        permit: NonZero<usize>,
        mut slot: schedule::Entry<'_, key::Handle, usize>,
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
