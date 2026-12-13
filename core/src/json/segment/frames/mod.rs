use std::{
    marker, mem,
    num::NonZero,
    ops::ControlFlow,
    task::{Poll, ready},
};

use o3::{
    alloc::{self, Global},
    buffer::storage,
};

use crate::json::{
    self, Error, Plain, Raw, Text,
    input::{Nesting, is_delimiter},
    parsing,
    segment::{self, Atom, Cursor, Sequence, cursor::Replay, input::Input},
    source::string::Scan,
};
use crate::request;

mod context;
mod sealed;
pub(super) use context::Context;
pub(super) use sealed::Sealed;

/// Representation of each element in a retained JSON array.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Mode {
    Frame,
    Plain,
    Raw,
}

/// Bytes admitted by this array's selected grammar, before owner binding.
#[repr(transparent)]
pub struct Captured<F> {
    bytes: storage::Shared,
    marker: marker::PhantomData<F>,
}

/// The admitted byte domain selected for each array element.
pub trait Capture<C: Context>: Sealed + Sized {
    type Value;
    const MODE: Mode;
    fn bind(context: C, bytes: Captured<Self>) -> Self::Value;
}

impl Capture<()> for Text<storage::Shared> {
    type Value = Self;
    const MODE: Mode = Mode::Frame;
    fn bind(_: (), bytes: Captured<Self>) -> Self::Value {
        Self::admitted(bytes.bytes)
    }
}

impl<'d> Capture<request::Id<'d>> for Text<storage::Shared> {
    type Value = Text<request::Bytes<'d>>;
    const MODE: Mode = Mode::Frame;
    fn bind(context: request::Id<'d>, bytes: Captured<Self>) -> Self::Value {
        Self::admitted(bytes.bytes).into_request(context)
    }
}

impl Capture<()> for Plain<storage::Shared> {
    type Value = Self;
    const MODE: Mode = Mode::Plain;
    fn bind(_: (), bytes: Captured<Self>) -> Self::Value {
        Self::admitted(bytes.bytes)
    }
}

impl<'d> Capture<request::Id<'d>> for Plain<storage::Shared> {
    type Value = Plain<request::Bytes<'d>>;
    const MODE: Mode = Mode::Plain;
    fn bind(context: request::Id<'d>, bytes: Captured<Self>) -> Self::Value {
        Self::admitted(bytes.bytes).into_request(context)
    }
}

impl Capture<()> for Raw<storage::Shared> {
    type Value = Self;
    const MODE: Mode = Mode::Raw;
    fn bind(_: (), bytes: Captured<Self>) -> Self::Value {
        Self::admitted(bytes.bytes)
    }
}

impl<'d> Capture<request::Id<'d>> for Raw<storage::Shared> {
    type Value = Raw<request::Bytes<'d>>;
    const MODE: Mode = Mode::Raw;
    fn bind(context: request::Id<'d>, bytes: Captured<Self>) -> Self::Value {
        Self::admitted(bytes.bytes).into_request(context)
    }
}

/// Cooperative materialization of a retained JSON array.
/// Copy states replay only a completed string's content in this same immutable
/// input. Their cursor and end stay with that input across budget yields.
pub struct Frames<'d, C: Context = (), F: Capture<C> = Text<storage::Shared>> {
    input: Input<'d>,
    cursor: Cursor,
    state: State,
    values: Vec<F::Value>,
    context: C,
    marker: marker::PhantomData<F>,
}

enum State {
    Array(Sequence),
    String { start: Cursor, string: Scan },
    Atom { start: Cursor, atom: Atom },
    Compound { start: Cursor, nesting: Nesting },
    Copy(Replay),
    Failed(Option<Error>),
}

impl<'d, C: Context, F: Capture<C>> Frames<'d, C, F> {
    pub fn admitted(input: segment::Admitted<'d>, context: C) -> Self {
        Self {
            input: input.input,
            cursor: Cursor::new(),
            state: State::Array(Sequence::Leading),
            values: Vec::new(),
            context,
            marker: marker::PhantomData,
        }
    }

    fn capture(&mut self, start: Cursor, end: usize, removed: usize) -> json::Result<()> {
        let len = end - start.absolute;
        let slot =
            alloc::raw::Vacant::try_one::<true>(&mut self.values).map_err(Error::Allocation)?;
        let owned = if removed == 0 {
            start.try_own(&self.input, len)?
        } else {
            None
        };
        self.state = if let Some(shared) = owned {
            Self::store(slot, self.context, shared)
        } else {
            let output = Global.try_vec(len - removed).map_err(Error::Allocation)?;
            State::Copy(Replay::new(start, end, output, removed != 0))
        };
        Ok(())
    }

    fn store(slot: alloc::raw::Vacant<'_, F::Value>, context: C, bytes: storage::Shared) -> State {
        slot.insert(F::bind(
            context,
            Captured {
                bytes,
                marker: marker::PhantomData,
            },
        ));
        State::Array(Sequence::Delimiter)
    }

    fn advance(&mut self, budget: NonZero<usize>) -> json::Result<ControlFlow<Vec<F::Value>>> {
        let mut left = budget.get();
        while let Some(budget) = NonZero::new(left) {
            let input = &mut self.input;
            match &mut self.state {
                State::Failed(_) => break,
                State::Array(seq) => {
                    let (byte, start) = match seq.next(&mut self.cursor, input, &mut left)? {
                        Poll::Pending => break,
                        Poll::Ready(None) => {
                            return Ok(ControlFlow::Break(mem::take(&mut self.values)));
                        }
                        Poll::Ready(Some(element)) => element,
                    };
                    if byte == b'"' {
                        self.state = State::String {
                            start: if F::MODE == Mode::Raw {
                                start
                            } else {
                                self.cursor
                            },
                            string: Scan::new(input.is_admitted()),
                        };
                    } else if F::MODE != Mode::Raw {
                        return Err(Error::Invalid);
                    } else if matches!(byte, b'{' | b'[') {
                        let nesting = if input.is_admitted() {
                            Nesting::admitted()
                        } else {
                            Nesting::start(byte)?
                        };
                        self.state = State::Compound { start, nesting };
                    } else {
                        let atom = Atom::new(byte, false)?;
                        self.state = State::Atom { start, atom };
                    }
                }
                State::String { start, string } => {
                    let (byte, advance) = self.cursor.read(input).ok_or(Error::Invalid)?;
                    let decoded = string.step(byte)?;
                    if decoded.is_none() {
                        let (end, removed) = match F::MODE {
                            Mode::Raw => (self.cursor.absolute + 1, 0),
                            Mode::Plain if string.removed() != 0 => {
                                return Err(Error::Invalid);
                            }
                            Mode::Plain | Mode::Frame => (self.cursor.absolute, string.removed()),
                        };
                        self.cursor.advance(advance);
                        left -= 1;
                        let start = *start;
                        self.capture(start, end, removed)?;
                    } else {
                        self.cursor.advance(advance);
                        left -= 1;
                    }
                }
                State::Atom { start, atom } => {
                    let (byte, advance) = self.cursor.read(input).ok_or(Error::Invalid)?;
                    if is_delimiter(byte) {
                        atom.finish::<()>()?;
                        let start = *start;
                        self.capture(start, self.cursor.absolute, 0)?;
                    } else {
                        *atom = atom.step(byte)?;
                        self.cursor.advance(advance);
                        left -= 1;
                    }
                }
                State::Compound { start, nesting } => {
                    if self.cursor.compound(input, nesting, &mut left)? {
                        let start = *start;
                        self.capture(start, self.cursor.absolute, 0)?;
                    }
                }
                State::Copy(replay) => {
                    if replay.is_done() {
                        let shared = replay.try_finish()?;
                        let slot = alloc::raw::Vacant::new(&mut self.values);
                        self.state = Self::store(slot, self.context, shared);
                    } else {
                        let copied = replay.try_copy(input, budget)?;
                        left -= copied.get();
                    }
                }
            }
        }
        Ok(ControlFlow::Continue(()))
    }
}

impl<'d, C: Context, F: Capture<C>> segment::Materialize<'d, Vec<F::Value>> for Frames<'d, C, F> {
    fn release(&mut self, budget: &mut usize) -> Poll<()> {
        if !matches!(self.state, State::Failed(_)) {
            self.state = State::Failed(None);
        }
        while !self.values.is_empty() {
            if *budget == 0 {
                return Poll::Pending;
            }
            drop(self.values.pop());
            *budget -= 1;
        }
        self.input.release(budget)
    }

    fn step(&mut self, budget: NonZero<usize>) -> Poll<Result<Vec<F::Value>, parsing::Error<'d>>> {
        if matches!(self.state, State::Failed(_)) {
            ready!(self.release(&mut budget.get()));
            if let State::Failed(error) = &mut self.state
                && let Some(error) = error.take()
            {
                return Poll::Ready(Err(error.into()));
            }
            return Poll::Pending;
        }
        match self.advance(budget) {
            Ok(ControlFlow::Continue(())) => Poll::Pending,
            Ok(ControlFlow::Break(values)) => Poll::Ready(Ok(values)),
            Err(error) => {
                self.state = State::Failed(Some(error));
                Poll::Pending
            }
        }
    }
}
