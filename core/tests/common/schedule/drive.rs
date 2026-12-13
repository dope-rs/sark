use std::num::NonZero;

use crate::common::schedule::{Drive, Slot, Step};

pub struct Driver {
    pub remaining: usize,
    pub probes: usize,
}

impl Drive<usize> for Driver {
    type Permit = NonZero<usize>;

    fn permit(&mut self) -> Option<Self::Permit> {
        self.probes += 1;
        self.remaining = self.remaining.checked_sub(1)?;
        Some(NonZero::<usize>::MIN)
    }

    fn turn(&mut self, permit: Self::Permit, mut slot: Slot<'_, usize>, advance: Step<'_>) {
        let class = advance.class();
        *slot.get_mut() += permit.get();
        advance.progress(slot, class, class);
    }
}
