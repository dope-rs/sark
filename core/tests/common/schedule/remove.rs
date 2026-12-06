use std::cell::Cell;

use o3::depot::{arena::slab::key, queue::indexed::lanes::entry};
use sark_core::manifold::schedule::{self, LANES, drive::Advance};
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
        mut slot: entry::raw::Slot<'_, key::Handle, Box<usize>, LANES, true>,
        terminal: Result<(), usize>,
    ) {
        self.repeat |= self
            .settled
            .replace((**slot.get_mut(), self.calls, terminal, self.dropped.get()))
            .is_some();
        if self.retain {
            slot.unlink::<false>();
        } else {
            slot.unlink::<true>();
        }
    }
}

impl<'a> Reject<'a> {
    pub fn drive(
        &mut self,
        run: &mut schedule::Runtime<key::Handle, Box<usize>, Blocked>,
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

    fn permit(&mut self) -> Option<Permit<'a>> {
        (self.calls == 0).then(|| Permit(self.dropped))
    }

    fn turn(
        &mut self,
        permit: Permit<'a>,
        slot: entry::raw::Slot<'_, key::Handle, Box<usize>, LANES, true>,
        advance: Advance<'_, key::Handle, Blocked>,
    ) {
        match advance.class() {
            schedule::WorkClass::Control => {
                self.calls += 1;
                self.live = !permit.0.get();
                drop(permit);
                self.settle(slot, Err(13));
            }
            schedule::WorkClass::Data => {
                self.data = true;
                drop(permit);
                self.settle(slot, Ok(()));
            }
        }
        advance.record(schedule::WorkClass::Control);
    }
}
