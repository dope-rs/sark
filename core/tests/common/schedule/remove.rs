use std::cell::Cell;

use o3::depot::arena::slab::key;
use sark_core::manifold::schedule;
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Blocked {
    Stream,
}

impl schedule::Block for Blocked {
    fn wait(self) -> schedule::Wait {
        match self {
            Self::Stream => schedule::Wait::Stream,
        }
    }
}

pub struct Permit<'a>(&'a Cell<bool>);

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

pub struct Reject<'a> {
    pub calls: usize,
    pub settled: Option<(usize, usize, Result<(), usize>, bool)>,
    pub repeat: bool,
    pub data: bool,
    pub retain: bool,
    pub live: bool,
    pub dropped: &'a Cell<bool>,
}

impl Reject<'_> {
    fn settle(
        &mut self,
        slot: schedule::Entry<'_, key::Handle, Box<usize>>,
        terminal: Result<(), usize>,
    ) -> schedule::ControlTurn<Blocked> {
        self.repeat |= self
            .settled
            .replace((**slot.get(), self.calls, terminal, self.dropped.get()))
            .is_some();
        if self.retain {
            slot.unlink();
        } else {
            slot.discard();
        }
        schedule::ControlTurn::idle()
    }
}

impl<'a> schedule::Driver<Box<usize>> for Reject<'a> {
    type Key = key::Handle;
    type Block = Blocked;
    type Permit = Permit<'a>;

    fn permit(&mut self) -> Option<Self::Permit> {
        (self.calls == 0).then(|| Permit(self.dropped))
    }

    fn turn(
        &mut self,
        permit: Self::Permit,
        slot: schedule::Entry<'_, Self::Key, Box<usize>>,
        class: schedule::WorkClass,
    ) -> schedule::ControlTurn<Blocked> {
        match class {
            schedule::WorkClass::Control => {
        self.calls += 1;
        self.live = !permit.0.get();
        drop(permit);
        self.settle(slot, Err(13))
    
            }
            schedule::WorkClass::Data => {
        self.data = true;
        drop(permit);
        self.settle(slot, Ok(()))
    
            }
        }
    }


}
