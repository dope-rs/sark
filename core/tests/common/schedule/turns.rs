use std::num::NonZero;

use sark_core::manifold::schedule::{self, ControlTurn, DataTurn, WorkClass};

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
        let mut class = advance.class();
        let step = match class {
            WorkClass::Control => {
                self.control += 1;
                let value = slot.get_mut();
                match value {
                    Stage::Head if self.control == 1 => {
                        DataTurn::Blocked(self.block.unwrap_or(Blocked::Egress))
                    }
                    Stage::Head => {
                        *value = Stage::Body;
                        DataTurn::Progress(WorkClass::Data)
                    }
                    Stage::Fused => {
                        *value = Stage::Body;
                        self.data += 1;
                        class = WorkClass::Data;
                        DataTurn::Blocked(Blocked::Egress)
                    }
                    Stage::Body => {
                        self.idle += 1;
                        DataTurn::Idle
                    }
                    Stage::Trailer => {
                        self.closed += 1;
                        DataTurn::Complete
                    }
                }
            }
            WorkClass::Data => {
                assert!(matches!(slot.get_mut(), Stage::Body));
                self.data += 1;
                if self.data == 1 {
                    DataTurn::Blocked(match self.block {
                        Some(Blocked::Egress) => Blocked::Egress,
                        _ => Blocked::Stream,
                    })
                } else {
                    *slot.get_mut() = Stage::Trailer;
                    DataTurn::Progress(WorkClass::Control)
                }
            }
        };
        advance.account(ControlTurn::from_step(step, class).apply(slot));
    }
}
