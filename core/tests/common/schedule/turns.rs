use std::num::NonZero;

use sark_core::manifold::schedule;

use crate::common::schedule::{Drive, Slot, Step};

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

#[derive(Debug, PartialEq, Eq)]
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
}

impl Drive<Stage> for Writer {
    type Permit = NonZero<usize>;

    fn permit(&mut self) -> Option<Self::Permit> {
        let permit = NonZero::new(self.remaining)?;
        self.remaining -= 1;
        Some(permit)
    }

    fn turn(&mut self, permit: Self::Permit, mut slot: Slot<'_, Stage>, advance: Step<'_>) {
        assert_eq!(permit.get(), self.remaining + 1);
        match advance.class() {
            schedule::WorkClass::Control => {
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
                assert!(matches!(slot.get_mut(), Stage::Body));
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
