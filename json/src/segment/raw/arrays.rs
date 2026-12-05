use std::{
    marker, mem,
    num::NonZero,
    ops::{self, ControlFlow},
    task::Poll,
};

use o3::{alloc, buffer::storage, mem::slot};

use crate::{
    Error, Nesting,
    input::is_whitespace,
    segment::{
        Admitted, Atom, Cursor, Decode, Decoder, End, Nested, Outcome,
        cursor::{Advance, Replay},
        frames::{self, Capture, Captured, Frames, Mode},
        input::{Input, Split},
        is_delimiter, nested,
    },
    source::string::Scan,
};

trait Sequence: Sized {
    const FIRST: Self;
    const NEXT: Self;
    const TRAILING: Self;
    const RELEASE: Self;

    fn open(
        &mut self,
        cursor: &mut Cursor,
        input: &Input<'_>,
        left: &mut usize,
    ) -> crate::Result<()> {
        let (byte, advance) = cursor.read(input).ok_or(Error::Invalid)?;
        if byte == b'[' {
            *self = Self::FIRST;
        } else if !is_whitespace(byte) {
            return Err(Error::Invalid);
        }
        cursor.advance(advance);
        *left -= 1;
        Ok(())
    }

    fn element(
        &mut self,
        cursor: &mut Cursor,
        input: &Input<'_>,
        end: End,
        left: &mut usize,
    ) -> crate::Result<Option<(u8, Advance)>> {
        let (byte, advance) = cursor.read(input).ok_or(Error::Invalid)?;
        if end == End::Allowed && byte == b']' {
            *self = Self::TRAILING;
        } else if !is_whitespace(byte) {
            return Ok(Some((byte, advance)));
        }
        cursor.advance(advance);
        *left -= 1;
        Ok(None)
    }

    fn delimit(
        &mut self,
        cursor: &mut Cursor,
        input: &Input<'_>,
        left: &mut usize,
    ) -> crate::Result<()> {
        let (byte, advance) = cursor.read(input).ok_or(Error::Invalid)?;
        match byte {
            b',' => *self = Self::NEXT,
            b']' => *self = Self::TRAILING,
            _ if is_whitespace(byte) => {}
            _ => return Err(Error::Invalid),
        }
        cursor.advance(advance);
        *left -= 1;
        Ok(())
    }

    fn tail(
        &mut self,
        cursor: &mut Cursor,
        input: &Input<'_>,
        left: &mut usize,
    ) -> crate::Result<()> {
        if cursor.absolute == input.len() {
            *self = Self::RELEASE;
        } else {
            let (byte, advance) = cursor.read(input).ok_or(Error::Invalid)?;
            if !is_whitespace(byte) {
                return Err(Error::Invalid);
            }
            cursor.advance(advance);
            *left -= 1;
        }
        Ok(())
    }
}

impl Sequence for frames::State {
    const FIRST: Self = Self::Element { end: End::Allowed };
    const NEXT: Self = Self::Element {
        end: End::Forbidden,
    };
    const TRAILING: Self = Self::Trailing;
    const RELEASE: Self = Self::Release;
}

impl<T: Decode<C>, C: Copy> Sequence for nested::State<'_, T, C> {
    const FIRST: Self = Self::Element { end: End::Allowed };
    const NEXT: Self = Self::Element {
        end: End::Forbidden,
    };
    const TRAILING: Self = Self::Trailing;
    const RELEASE: Self = Self::Release;
}

fn capture<'d, C: frames::Context, F: Capture<C>>(
    frames: &mut Frames<'d, C, F>,
    range: ops::Range<usize>,
    removed: usize,
) -> crate::Result<()> {
    alloc::VecExt::try_reserve(&mut frames.values, 1).map_err(Error::Allocation)?;
    let owned = if removed == 0 {
        frames.input.try_own(range.clone())?
    } else {
        None
    };
    if let Some(shared) = owned {
        store(frames, shared);
    } else {
        let output = alloc::VecExt::try_new(range.len() - removed).map_err(Error::Allocation)?;
        let cursor = Cursor::at(&frames.input, range.start).ok_or(Error::Invalid)?;
        frames.state = frames::State::Copy(Replay::new(cursor, range.end, output, removed != 0));
    }
    Ok(())
}

fn store<'d, C: frames::Context, F: Capture<C>>(
    frames: &mut Frames<'d, C, F>,
    bytes: storage::Shared,
) {
    // SAFETY: capture reserved this slot; copying preserves the exclusive values table.
    (unsafe { alloc::raw::Vacant::new(&mut frames.values) }).insert(F::bind(
        frames.context,
        Captured {
            bytes,
            marker: marker::PhantomData,
        },
    ));
    frames.state = frames::State::Delimiter;
}

fn frames<'d, C: frames::Context, F: Capture<C>>(
    frames: &mut Frames<'d, C, F>,
    budget: NonZero<usize>,
) -> crate::Result<ControlFlow<Vec<F::Value>>> {
    let mut left = budget.get();
    while let Some(budget) = NonZero::new(left) {
        let input = &frames.input;
        match &mut frames.state {
            frames::State::Failed(_) => break,
            frames::State::Leading => frames.state.open(&mut frames.cursor, input, &mut left)?,
            frames::State::Element { end } => {
                let end = *end;
                if let Some((byte, advance)) =
                    frames
                        .state
                        .element(&mut frames.cursor, input, end, &mut left)?
                {
                    if byte == b'"' {
                        frames.cursor.advance(advance);
                        left -= 1;
                        frames.state = frames::State::String {
                            start: frames.cursor.absolute,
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
                        let start = frames.cursor.absolute;
                        frames.cursor.advance(advance);
                        left -= 1;
                        frames.state = frames::State::Compound { start, nesting };
                    } else {
                        let atom = Atom::new(byte, false)?;
                        frames.state = frames::State::Atom {
                            start: frames.cursor.absolute,
                            atom,
                        };
                    }
                }
            }
            frames::State::String { start, string } => {
                let (byte, advance) = frames.cursor.read(input).ok_or(Error::Invalid)?;
                let decoded = string.step(byte)?;
                if decoded.is_none() {
                    let (range, removed) = match F::MODE {
                        Mode::Raw => (*start - 1..frames.cursor.absolute + 1, 0),
                        Mode::Plain if string.removed() != 0 => {
                            return Err(Error::Invalid);
                        }
                        Mode::Plain | Mode::Frame => {
                            (*start..frames.cursor.absolute, string.removed())
                        }
                    };
                    frames.cursor.advance(advance);
                    left -= 1;
                    capture(frames, range, removed)?;
                } else {
                    frames.cursor.advance(advance);
                    left -= 1;
                }
            }
            frames::State::Atom { start, atom } => {
                let (byte, advance) = frames.cursor.read(input).ok_or(Error::Invalid)?;
                if is_delimiter(byte) {
                    atom.finish()?;
                    let range = *start..frames.cursor.absolute;
                    capture(frames, range, 0)?;
                } else {
                    *atom = atom.step(byte)?;
                    frames.cursor.advance(advance);
                    left -= 1;
                }
            }
            frames::State::Compound { start, nesting } => {
                let (byte, advance) = frames.cursor.read(input).ok_or(Error::Invalid)?;
                let done = nesting.step(byte)?;
                frames.cursor.advance(advance);
                left -= 1;
                if done {
                    let range = *start..frames.cursor.absolute;
                    capture(frames, range, 0)?;
                }
            }
            frames::State::Copy(replay) => {
                if replay.is_done() {
                    let shared = replay.try_finish()?;
                    store(frames, shared);
                } else {
                    let copied = replay.try_copy(input, budget)?;
                    left -= copied.get();
                }
            }
            frames::State::Delimiter => {
                frames.state.delimit(&mut frames.cursor, input, &mut left)?
            }
            frames::State::Trailing => frames.state.tail(&mut frames.cursor, input, &mut left)?,
            frames::State::Release => {
                if frames.input.release(&mut left).0.is_ready() {
                    return Ok(ControlFlow::Break(mem::take(&mut frames.values)));
                }
            }
        }
    }
    Ok(ControlFlow::Continue(()))
}

fn nested<'d, T: Decode<C>, C: Copy>(
    rows: &mut Nested<'d, T, C>,
    budget: NonZero<usize>,
) -> Result<ControlFlow<Vec<T>>, crate::parsing::Error<'d>> {
    let mut left = budget.get();
    while let Some(work) = NonZero::new(left) {
        let input = &rows.input;
        match &mut rows.state {
            nested::State::Leading => rows.state.open(&mut rows.cursor, input, &mut left)?,
            nested::State::Element { end } => {
                let end = *end;
                if let Some((byte, advance)) =
                    rows.state
                        .element(&mut rows.cursor, input, end, &mut left)?
                {
                    if !matches!(byte, b'{' | b'[') {
                        return Err(Error::Invalid.into());
                    }
                    let nesting = if input.is_admitted() {
                        Nesting::admitted()
                    } else {
                        Nesting::start(byte)?
                    };
                    let start = rows.cursor.absolute;
                    rows.cursor.advance(advance);
                    left -= 1;
                    rows.state = nested::State::Group { start, nesting };
                }
            }
            nested::State::Group { start, nesting } => {
                let (byte, advance) = rows.cursor.read(input).ok_or(Error::Invalid)?;
                let done = nesting.step(byte)?;
                rows.cursor.advance(advance);
                left -= 1;
                if done {
                    let parts = Split::new(input, *start..rows.cursor.absolute)?;
                    alloc::VecExt::try_reserve(&mut rows.values, 1).map_err(Error::Allocation)?;
                    rows.state = nested::State::Projecting(parts);
                }
            }
            nested::State::Projecting(parts) => {
                let ready = parts.step(input, &mut left)?;
                if let Some(input) = ready {
                    rows.state = nested::State::Starting(Admitted { input });
                }
            }
            nested::State::Starting(input) => {
                let worker = Decoder::try_admitted(input, rows.context)?;
                rows.state = nested::State::Decoding(worker);
            }
            nested::State::Decoding(worker) => match worker.poll(work, ControlFlow::Break(())) {
                Poll::Ready(Ok(ControlFlow::Continue(never))) => match never {},
                Poll::Pending => return Ok(ControlFlow::Continue(())),
                Poll::Ready(Ok(ControlFlow::Break(((), value)))) => {
                    // SAFETY: Group reserved this slot; projection and decoding preserve it.
                    (unsafe { alloc::raw::Vacant::new(&mut rows.values) }).insert(value);
                    rows.state = nested::State::Delimiter;
                    return Ok(ControlFlow::Continue(()));
                }
                Poll::Ready(Err(error)) => return Err(error),
            },
            nested::State::Delimiter => rows.state.delimit(&mut rows.cursor, input, &mut left)?,
            nested::State::Trailing => rows.state.tail(&mut rows.cursor, input, &mut left)?,
            nested::State::Release => {
                if rows.input.release(&mut left).0.is_ready() {
                    return Ok(ControlFlow::Break(mem::take(&mut rows.values)));
                }
            }
        }
    }
    Ok(ControlFlow::Continue(()))
}

// SAFETY: only the supplied owner is returned; terminal output drops that exact state.
unsafe impl<'d, C: frames::Context, F: Capture<C>> super::Materialize<'d, Vec<F::Value>>
    for Frames<'d, C, F>
{
    fn release(&mut self, budget: &mut usize) -> Poll<()> {
        if !matches!(self.state, frames::State::Failed(_)) {
            self.state = frames::State::Failed(None);
        }
        while !self.values.is_empty() {
            if *budget == 0 {
                return Poll::Pending;
            }
            drop(self.values.pop());
            *budget -= 1;
        }
        self.input.release(budget).0
    }

    fn step<'a>(
        mut owner: slot::Occupied<'a, Self>,
        budget: NonZero<usize>,
    ) -> Outcome<'d, slot::Occupied<'a, Self>, Vec<F::Value>> {
        let state = owner.get_mut();
        if matches!(state.state, frames::State::Failed(_)) {
            let mut left = budget.get();
            if super::Materialize::release(state, &mut left).is_pending() {
                return Outcome::Pending(owner);
            }
            if let frames::State::Failed(error) = &mut state.state
                && let Some(error) = error.take()
            {
                return Outcome::Failed(error.into());
            }
            return Outcome::Pending(owner);
        }
        match frames(state, budget) {
            Ok(ControlFlow::Continue(())) => Outcome::Pending(owner),
            Ok(ControlFlow::Break(values)) => Outcome::Ready(values),
            Err(error) => {
                state.state = frames::State::Failed(Some(error));
                Outcome::Pending(owner)
            }
        }
    }
}

// SAFETY: only the supplied owner is returned; terminal output drops that exact state.
unsafe impl<'d, T: Decode<C>, C: Copy> super::Materialize<'d, Vec<T>> for Nested<'d, T, C> {
    fn release(&mut self, budget: &mut usize) -> Poll<()> {
        self.error.get_or_insert(Ok(()));
        let state = match &mut self.state {
            nested::State::Projecting(parts) => parts.release(budget),
            nested::State::Starting(input) => input.release(budget),
            nested::State::Decoding(worker) => worker.release(budget),
            nested::State::Leading
            | nested::State::Element { .. }
            | nested::State::Group { .. }
            | nested::State::Delimiter
            | nested::State::Trailing
            | nested::State::Release => Poll::Ready(()),
        };
        if state.is_pending() {
            return Poll::Pending;
        }
        if Self::retire(&mut self.values, budget).is_pending() {
            return Poll::Pending;
        }
        self.input.release(budget).0
    }

    fn step<'a>(
        mut owner: slot::Occupied<'a, Self>,
        budget: NonZero<usize>,
    ) -> Outcome<'d, slot::Occupied<'a, Self>, Vec<T>> {
        let state = owner.get_mut();
        if state.error.is_some() {
            let mut left = budget.get();
            if super::Materialize::release(state, &mut left).is_pending() {
                return Outcome::Pending(owner);
            }
            return match state.error.take() {
                Some(Err(error)) => Outcome::Failed(error),
                error => {
                    state.error = error;
                    Outcome::Pending(owner)
                }
            };
        }
        match nested(state, budget) {
            Ok(ControlFlow::Continue(())) => Outcome::Pending(owner),
            Ok(ControlFlow::Break(values)) => Outcome::Ready(values),
            Err(error) => {
                state.error = Some(Err(error));
                Outcome::Pending(owner)
            }
        }
    }
}
