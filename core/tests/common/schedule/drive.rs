use std::num::NonZero;

use o3::depot::{arena::slab::key, map::keyed::exact::phase, queue::indexed::lanes::entry};
use sark_core::manifold::schedule::{self, LANES, drive::Advance};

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
        &mut self,
        run: &mut schedule::Runtime<key::Handle, usize, Block>,
    ) -> schedule::Report {
        let mut round = run.round::<false>();
        while let Some((entry, advance)) = round.next_entry() {
            let Some(permit) = self.permit() else {
                break;
            };
            self.turn(permit, entry, advance);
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
        mut slot: entry::raw::Slot<'_, key::Handle, usize, LANES, phase::Occupied>,
        advance: Advance<'_, key::Handle, Block>,
    ) {
        let class = advance.class();
        *slot.get_mut() += permit.get();
        advance.progress(slot, class, class);
    }
}
