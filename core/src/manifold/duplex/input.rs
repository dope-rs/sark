//! Carrier-generic duplex input ownership and terminal ordering.
use o3::buffer::{segments, write};
use std::{borrow::BorrowMut, convert::Infallible};

use crate::manifold::{
    duplex::{self, machine},
    stream::Boundary,
};

/// A carrier buffer whose physical owners can enter the canonical duplex ABI.
/// Implementations are statically dispatched; no erased storage or callback is
/// present in the hot path.
pub trait Buf<'d> {
    type Input;
    type Error;
    type Receipt;
    fn state(&self) -> Buffer;

    fn push(&mut self, input: Self::Input) -> Result<(), Rejected<Self::Input, Self::Error>>;

    fn take(&mut self) -> Take<'d, Self::Receipt>;
}

/// Exact occupancy of a carrier-owned input buffer.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Buffer {
    Empty,
    Queued,
}

/// Exact commit result of removing one carrier input quantum.
pub enum Take<'d, R> {
    Empty,
    Item {
        input: segments::raw::Data<'d, (), Infallible>,
        receipt: R,
    },
}

use o3::mem::Rejected;

/// Failure to admit one carrier input into an established duplex direction.
#[must_use = "a rejected duplex input remains an affine owner"]
#[derive(Debug)]
pub enum PushError<I, E> {
    Finished(I),
    Buffer(Rejected<I, E>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Phase {
    Open,
    Finished,
    Closed,
}

impl From<Buffer> for Phase {
    fn from(state: Buffer) -> Self {
        match state {
            Buffer::Empty => Self::Closed,
            Buffer::Queued => Self::Finished,
        }
    }
}

/// Exact scheduling demand of the carrier input direction.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Work {
    Idle,
    Ready,
}

/// One protocol-neutral session paired with its carrier-owned input buffer.
pub struct State<'d, D, B>
where
    D: duplex::Session<'d>,
{
    raw: machine::Machine<'d, D>,
    buffer: B,
    phase: Phase,
}

/// Exact removal disposition for one carrier input quantum.
#[derive(PartialEq, Eq)]
#[must_use = "consume the affine receipt for the input callback that ran"]
pub enum Feed<R> {
    Idle,
    Consumed(R),
}

impl<'d, D, B> State<'d, D, B>
where
    D: duplex::Session<'d>,
    B: Buf<'d>,
{
    pub fn open(session: D, buffer: B) -> Self {
        Self {
            raw: machine::Machine::new(session),
            buffer,
            phase: Phase::Open,
        }
    }

    pub fn finished(session: D, buffer: B) -> Self {
        Self {
            raw: machine::Machine::with_finish(session),
            buffer,
            phase: Phase::Finished,
        }
    }

    /// Cancels the session and returns its queued carrier input.
    pub fn into_buffer(self) -> B {
        self.buffer
    }

    pub fn work(&self) -> Work {
        match self.raw.progress() {
            machine::Progress::Turn => Work::Ready,
            machine::Progress::Idle
                if self.phase != Phase::Closed && self.buffer.state() == Buffer::Queued =>
            {
                Work::Ready
            }
            machine::Progress::Idle | machine::Progress::Finished => Work::Idle,
        }
    }

    /// Appends one exact DATA owner to the carrier buffer without exposing the
    /// session machine between admission and callback consumption.
    pub fn push(
        &mut self,
        input: B::Input,
        boundary: Boundary,
    ) -> Result<(), PushError<B::Input, B::Error>> {
        if self.phase != Phase::Open || self.raw.progress() == machine::Progress::Finished {
            return Err(PushError::Finished(input));
        }
        self.buffer.push(input).map_err(PushError::Buffer)?;
        if matches!(boundary, Boundary::End) {
            self.raw.mark_fin();
            self.phase = self.buffer.state().into();
        }
        Ok(())
    }

    /// Records one peer FIN. Empty input can enter the machine immediately;
    /// queued bytes retain priority over the terminal callback.
    pub fn finish(&mut self) -> Result<(), machine::FinishError> {
        match self.phase {
            Phase::Open => {
                self.raw.finish()?;
                self.phase = self.buffer.state().into();
                Ok(())
            }
            Phase::Finished => Err(machine::FinishError::Finished),
            Phase::Closed => Err(machine::FinishError::Closed),
        }
    }

    pub fn prepare<'turn, 'out, L: BorrowMut<usize>>(
        &'turn mut self,
        prefix: write::raw::Stage<'turn, 'out, L>,
        scratch: &mut Vec<u8>,
    ) -> (duplex::Prepared<'turn, 'out, 'd, D, L>, Feed<B::Receipt>) {
        let feed = self.feed();
        (self.raw.prepare(prefix, scratch), feed)
    }

    fn feed(&mut self) -> Feed<B::Receipt> {
        if self.phase == Phase::Closed {
            return Feed::Idle;
        }
        let slot = match self.raw.input() {
            machine::Access::Vacant(slot) => slot,
            machine::Access::Blocked => return Feed::Idle,
        };
        match self.buffer.take() {
            Take::Empty => Feed::Idle,
            Take::Item { input, receipt } => {
                slot.commit(input);
                if self.phase == Phase::Finished {
                    self.phase = self.buffer.state().into();
                }
                Feed::Consumed(receipt)
            }
        }
    }
}
