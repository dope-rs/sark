use std::num::NonZero;

use o3::depot::{arena::slab::key, map::keyed::exact::phase, queue::indexed::lanes::entry};
use sark_core::manifold::schedule::{self, LANES, drive::Advance};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Blocked {
    Egress,
    Connection,
    Stream,
}

impl schedule::Block for Blocked {
    fn wait(self) -> schedule::Wait {
        match self {
            Self::Egress => schedule::Wait::Egress,
            Self::Connection => schedule::Wait::Connection,
            Self::Stream => schedule::Wait::Stream,
        }
    }
}

#[derive(Debug)]
pub enum Stage {
    Head,
    Fused,
    Body,
    Trailer,
}

#[derive(Default)]
pub struct Writer {
    pub block: Option<Blocked>,
    pub remaining: usize,
    pub control: usize,
    pub data: usize,
    pub idle: usize,
    pub closed: usize,
    pub invalid: bool,
}

impl Writer {
    pub fn drive(
        &mut self,
        run: &mut schedule::Runtime<key::Handle, Stage, Blocked>,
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
        let permit = NonZero::new(self.remaining)?;
        self.remaining -= 1;
        Some(permit)
    }

    fn turn(
        &mut self,
        permit: NonZero<usize>,
        mut slot: entry::raw::Slot<'_, key::Handle, Stage, LANES, phase::Occupied>,
        advance: Advance<'_, key::Handle, Blocked>,
    ) {
        match advance.class() {
            schedule::WorkClass::Control => {
                self.invalid |= permit.get() != self.remaining + 1;
                self.control += 1;
                let value = slot.get_mut();
                match value {
                    Stage::Head if self.control == 1 => {
                        advance.blocked(
                            slot,
                            self.block.unwrap_or(Blocked::Egress),
                            schedule::WorkClass::Control,
                        );
                    }
                    Stage::Head => {
                        *value = Stage::Body;
                        advance.progress(
                            slot,
                            schedule::WorkClass::Data,
                            schedule::WorkClass::Control,
                        );
                    }
                    Stage::Fused => {
                        *value = Stage::Body;
                        self.data += 1;
                        advance.blocked(slot, Blocked::Egress, schedule::WorkClass::Data);
                    }
                    Stage::Body => {
                        self.idle += 1;
                        advance.idle(slot, schedule::WorkClass::Control);
                    }
                    Stage::Trailer => {
                        self.closed += 1;
                        advance.complete(slot, schedule::WorkClass::Control);
                    }
                }
            }
            schedule::WorkClass::Data => {
                self.invalid |=
                    permit.get() != self.remaining + 1 || !matches!(slot.get_mut(), Stage::Body);
                self.data += 1;
                if self.data == 1 {
                    advance.blocked(
                        slot,
                        match self.block {
                            Some(Blocked::Egress) => Blocked::Egress,
                            _ => Blocked::Stream,
                        },
                        schedule::WorkClass::Data,
                    );
                } else {
                    *slot.get_mut() = Stage::Trailer;
                    advance.progress(
                        slot,
                        schedule::WorkClass::Control,
                        schedule::WorkClass::Data,
                    );
                }
            }
        }
    }
}
