use std::cell::Cell;

use sark_core::manifold::schedule;

use crate::common::schedule::{Drive, Slot, Step};

pub struct Permit<'a>(&'a Cell<bool>);

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

pub struct Reject<'a> {
    pub calls: usize,
    pub settled: Option<(usize, usize, Result<(), usize>, bool)>,
    pub retain: bool,
    pub dropped: &'a Cell<bool>,
}

impl Reject<'_> {
    fn settle(&mut self, mut slot: Slot<'_, Box<usize>>, terminal: Result<(), usize>) {
        assert!(self.settled.is_none());
        self.settled = Some((**slot.get_mut(), self.calls, terminal, self.dropped.get()));
        if self.retain {
            slot.idle();
        } else {
            slot.retire();
        }
    }
}

impl<'a> Drive<Box<usize>> for Reject<'a> {
    type Permit = Permit<'a>;

    fn permit(&mut self) -> Option<Self::Permit> {
        if self.calls == 0 {
            Some(Permit(self.dropped))
        } else {
            None
        }
    }

    fn turn(&mut self, permit: Self::Permit, slot: Slot<'_, Box<usize>>, advance: Step<'_>) {
        assert!(advance.class() == schedule::WorkClass::Control);
        self.calls += 1;
        assert!(!permit.0.get());
        drop(permit);
        self.settle(slot, Err(13));
        advance.record(schedule::WorkClass::Control);
    }
}
