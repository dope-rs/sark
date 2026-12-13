//! Affine duplex transition machine.
use std::{borrow::BorrowMut, convert::Infallible, ops::ControlFlow};

use o3::buffer::{segments, write};

use crate::manifold::duplex;

const INPUT_FINISH_PENDING: u8 = 1;
const INPUT_FINISH_HELD: u8 = 1 << 1;
const INITIAL_ACTIVATION: u8 = 1 << 2;

#[derive(Clone, Copy)]
#[repr(u8)]
enum Phase {
    Idle,
    Turn,
    Action(Staged),
    Finished,
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum Resume {
    Idle,
    Turn,
}

#[derive(Clone, Copy)]
struct Staged {
    directive: duplex::Directive,
    resume: Resume,
}

/// Exact disposition of the session output half.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Output {
    Open,
    Finished,
}

/// Exact session owner with one mutually exclusive input/output slot.
pub struct Machine<'d, D: duplex::Session<'d>> {
    /// Released before the session that produced it.
    pending: Option<segments::raw::Data<'d, (), Infallible>>,
    session: D,
    phase: Phase,
    flags: u8,
    output: Output,
}

/// Exclusive vacant input slot bound to one machine borrow.
#[must_use = "commit the input owner or keep it at the carrier boundary"]
pub struct Input<'a, 'd, D: duplex::Session<'d>>(&'a mut Machine<'d, D>);
/// Exact availability of the session's one callback input slot.
pub enum Access<T> {
    Vacant(T),
    Blocked,
}
/// Exact current progress of the session machine.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Progress {
    Idle,
    Turn,
    Finished,
}
/// Exact retention of an observed orderly input finish.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Hold {
    Released,
    Held,
}
impl<'d, D: duplex::Session<'d>> Input<'_, 'd, D> {
    pub fn commit(self, input: segments::raw::Data<'d, (), Infallible>) {
        self.0.pending = Some(input);
    }
}
/// Transport disposition causally adjacent to one admitted output.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum End {
    Open,
    FinishOutput,
    FinishSession,
}

/// Projected state produced by the same reducer as the physical commit.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum After {
    Idle,
    Turn,
    Finished,
}

/// Protocol-neutral result of one machine transaction.
pub enum Transaction<R, E> {
    Idle,
    Committed { receipt: R, after: After },
    Pending { receipt: R },
    Rejected(E),
    Violation(Violation),
}

/// A session/carrier contract violation detected at the canonical boundary.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Violation {
    OutputAfterFinish,
    PrefixPending,
}

/// Rejection of one orderly peer-input terminal transition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FinishError {
    Finished,
    Closed,
}

pub struct Emission<'turn, 'out, 'd, D: duplex::Session<'d>, L> {
    machine: &'turn mut Machine<'d, D>,
    prefix: write::raw::Stage<'turn, 'out, L>,
    staged: Staged,
}

impl<'d, D: duplex::Session<'d>, L: BorrowMut<usize>> Emission<'_, '_, 'd, D, L> {
    pub const fn end(&self) -> End {
        match (self.machine.output, self.staged.directive) {
            (Output::Finished, _)
            | (Output::Open, duplex::Directive::Wait | duplex::Directive::Activate) => End::Open,
            (Output::Open, duplex::Directive::FinishOutput) => End::FinishOutput,
            (Output::Open, duplex::Directive::FinishSession) => End::FinishSession,
        }
    }

    pub fn output(&mut self) -> &mut Option<segments::raw::Data<'d, (), Infallible>> {
        &mut self.machine.pending
    }

    pub fn commit(self) -> After {
        self.prefix.commit();
        self.machine.commit(self.staged)
    }

    pub fn pending<R, E>(mut self, receipt: R) -> Transaction<R, E> {
        if !self.prefix.body().is_empty() {
            let output = self.machine.pending.take();
            self.machine.terminate();
            drop(output);
            return Transaction::Violation(Violation::PrefixPending);
        }
        Transaction::Pending { receipt }
    }

    pub fn reject<E>(self, error: E) -> E {
        self.machine.terminate();
        error
    }
}

impl<'d, D: duplex::Session<'d>> Machine<'d, D> {
    pub fn new(inner: D) -> Self {
        Self {
            session: inner,
            pending: None,
            phase: Phase::Turn,
            flags: INITIAL_ACTIVATION,
            output: Output::Open,
        }
    }

    pub(super) fn with_finish(inner: D) -> Self {
        Self {
            flags: INPUT_FINISH_PENDING | INPUT_FINISH_HELD | INITIAL_ACTIVATION,
            ..Self::new(inner)
        }
    }

    /// Validates the one callback slot and binds vacancy to this borrow.
    pub fn input(&mut self) -> Access<Input<'_, 'd, D>> {
        match self.access() {
            Access::Vacant(()) => Access::Vacant(Input(self)),
            Access::Blocked => Access::Blocked,
        }
    }

    pub fn access(&self) -> Access<()> {
        if self.pending.is_none() && matches!(self.phase, Phase::Idle | Phase::Turn) {
            Access::Vacant(())
        } else {
            Access::Blocked
        }
    }

    pub fn progress(&self) -> Progress {
        if self.pending.is_some() || self.flags & INPUT_FINISH_PENDING != 0 {
            return Progress::Turn;
        }
        match self.phase {
            Phase::Idle => Progress::Idle,
            Phase::Turn | Phase::Action(_) => Progress::Turn,
            Phase::Finished => Progress::Finished,
        }
    }

    pub fn egress(
        &mut self,
        scratch: &mut Vec<u8>,
    ) -> ControlFlow<Result<After, Violation>, &mut Self> {
        if self.progress() != Progress::Turn {
            return ControlFlow::Break(Ok(After::Idle));
        }
        if matches!(self.output, Output::Open) {
            return ControlFlow::Continue(self);
        }
        let mut bytes = [];
        let mut output = write::raw::Slice::new(&mut bytes);
        let Some(staged) = self.advance(output.reborrow(), scratch) else {
            return ControlFlow::Break(Ok(After::Idle));
        };
        if self.pending.is_some() {
            self.terminate();
            return ControlFlow::Break(Err(Violation::OutputAfterFinish));
        }
        ControlFlow::Break(Ok(self.commit(staged)))
    }

    pub const fn hold(&self) -> Hold {
        if self.flags & INPUT_FINISH_HELD == 0 {
            Hold::Released
        } else {
            Hold::Held
        }
    }

    pub fn finish(&mut self) -> Result<(), FinishError> {
        if self.progress() == Progress::Finished {
            return Err(FinishError::Closed);
        }
        if self.hold() == Hold::Held {
            return Err(FinishError::Finished);
        }
        self.mark_fin();
        Ok(())
    }

    pub(super) fn mark_fin(&mut self) {
        self.flags |= INPUT_FINISH_PENDING | INPUT_FINISH_HELD;
    }

    pub fn prepare<'turn, 'out, L: BorrowMut<usize>>(
        &'turn mut self,
        mut prefix: write::raw::Stage<'turn, 'out, L>,
        scratch: &mut Vec<u8>,
    ) -> duplex::Prepared<'turn, 'out, 'd, D, L> {
        let Some(staged) = self.advance(prefix.body(), scratch) else {
            return Ok(None);
        };
        if matches!(self.output, Output::Finished)
            && (!prefix.body().is_empty() || self.pending.is_some())
        {
            self.terminate();
            return Err(Violation::OutputAfterFinish);
        }
        Ok(Some(Emission {
            machine: self,
            prefix,
            staged,
        }))
    }

    fn advance(
        &mut self,
        mut output: write::raw::Slice<'_, &mut usize>,
        scratch: &mut Vec<u8>,
    ) -> Option<Staged> {
        match self.phase {
            Phase::Action(staged) => Some(staged),
            Phase::Idle | Phase::Turn | Phase::Finished => {
                let pending = self.pending.is_some();
                let turn = matches!(self.phase, Phase::Turn);
                let finish = self.flags & INPUT_FINISH_PENDING != 0;
                if !pending && !turn && !finish {
                    return None;
                }
                let activate = turn && (!finish || self.flags & INITIAL_ACTIVATION != 0);
                let resume = if turn && (pending || !activate) {
                    Resume::Turn
                } else {
                    Resume::Idle
                };
                let action = if let Some(input) = self.pending.take() {
                    self.session
                        .receive(input, output.reborrow(), scratch, &mut self.pending)
                } else if activate {
                    self.flags &= !INITIAL_ACTIVATION;
                    self.session
                        .activate(output.reborrow(), scratch, &mut self.pending)
                } else {
                    self.flags &= !INPUT_FINISH_PENDING;
                    self.session
                        .finish(output.reborrow(), scratch, &mut self.pending)
                };
                let staged = Staged {
                    directive: action,
                    resume,
                };
                self.phase = Phase::Action(staged);
                Some(staged)
            }
        }
    }

    fn commit(&mut self, staged: Staged) -> After {
        let resume = match staged.resume {
            Resume::Idle => After::Idle,
            Resume::Turn => After::Turn,
        };
        let after = match staged.directive {
            duplex::Directive::FinishOutput if self.flags != INPUT_FINISH_HELD => {
                self.output = Output::Finished;
                resume
            }
            duplex::Directive::FinishSession | duplex::Directive::FinishOutput => {
                self.flags = 0;
                self.output = Output::Finished;
                After::Finished
            }
            duplex::Directive::Activate => After::Turn,
            duplex::Directive::Wait => resume,
        };
        self.phase = match after {
            After::Idle => Phase::Idle,
            After::Turn => Phase::Turn,
            After::Finished => Phase::Finished,
        };
        if after == After::Idle && self.flags & INPUT_FINISH_PENDING != 0 {
            After::Turn
        } else {
            after
        }
    }

    fn terminate(&mut self) {
        self.pending = None;
        self.phase = Phase::Finished;
        self.flags = 0;
        self.output = Output::Finished;
    }

    /// Retires the session once at the adapter's observable close boundary.
    pub fn retire(&mut self) {
        if matches!(self.phase, Phase::Finished) {
            return;
        }
        self.terminate();
    }
}

const _: () = {
    assert!(core::mem::size_of::<Resume>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Resume>() == core::mem::align_of::<bool>());
    assert!(core::mem::size_of::<Staged>() == 2);
    assert!(core::mem::align_of::<Staged>() == 1);
    assert!(core::mem::size_of::<After>() == core::mem::size_of::<u8>());
    assert!(core::mem::align_of::<After>() == core::mem::align_of::<u8>());
    assert!(core::mem::size_of::<Output>() == core::mem::size_of::<u8>());
    assert!(core::mem::align_of::<Output>() == core::mem::align_of::<u8>());
    assert!(
        core::mem::size_of::<Machine<'static, duplex::Never>>()
            == core::mem::size_of::<Option<segments::raw::Data<'static, (), Infallible>>>()
                + core::mem::size_of::<usize>()
    );
    assert!(
        core::mem::size_of::<Input<'static, 'static, duplex::Never>>()
            == core::mem::size_of::<usize>()
    );
};
