use std::num::NonZero;

use o3::depot::arena::slab::key;
use sark_core::manifold::schedule;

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
        &mut self, run: &mut schedule::Runtime<key::Handle, Stage, Blocked>,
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
        let permit = NonZero::new(self.remaining)?;
        self.remaining -= 1;
        Some(permit)
    }

    fn turn(
        &mut self,
        permit: NonZero<usize>,
        mut slot: schedule::Entry<'_, key::Handle, Stage>,
        class: schedule::WorkClass,
    ) -> schedule::ControlTurn<Blocked> {
        match class {
            schedule::WorkClass::Control => {
        self.invalid |= permit.get() != self.remaining + 1;
        self.control += 1;
        let value = slot.get_mut();
        let turn = match value {
            Stage::Head if self.control == 1 => {
                schedule::ControlTurn::blocked(self.block.unwrap_or(Blocked::Egress))
            }
            Stage::Head => {
                *value = Stage::Body;
                schedule::ControlTurn::progress(schedule::WorkClass::Data)
            }
            Stage::Fused => {
                *value = Stage::Body;
                self.data += 1;
                schedule::ControlTurn::fused(
                    schedule::Turn::Blocked(Blocked::Egress),
                    schedule::WorkClass::Data,
                )
            }
            Stage::Body => {
                self.idle += 1;
                schedule::ControlTurn::idle()
            }
            Stage::Trailer => {
                self.closed += 1;
                schedule::ControlTurn::complete()
            }
        };
        turn.apply(slot)
    
            }
            schedule::WorkClass::Data => {
        self.invalid |= permit.get() != self.remaining + 1 || !matches!(slot.get(), Stage::Body);
        self.data += 1;
        let turn = if self.data == 1 {
            schedule::ControlTurn::fused(schedule::Turn::Blocked(match self.block {
                Some(Blocked::Egress) => Blocked::Egress,
                _ => Blocked::Stream,
            }), schedule::WorkClass::Data)
        } else {
            *slot.get_mut() = Stage::Trailer;
            schedule::ControlTurn::fused(schedule::Turn::Progress, schedule::WorkClass::Control)
        };
        turn.apply(slot)
    
            }
        }
    }


}
