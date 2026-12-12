use std::{
    convert::Infallible,
    marker,
    mem::{self, MaybeUninit},
    num::NonZero,
    ops::ControlFlow,
    ptr,
    task::Poll,
};

use o3::{
    alloc::{self, BoxExt},
    buffer::storage,
    mem::slot,
};

use crate::{
    Error, Nesting,
    input::is_delimiter,
    segment::{
        Atom, Cursor, Decode, Layout, Nested, Outcome, Sequence, State,
        cursor::Replay,
        frames::{self, Capture, Captured, Frames, Mode},
        input::{Input, Split},
        nested,
        scanner::{Object, Released, Stream},
    },
    source::string::Scan,
};

#[repr(transparent)]
pub(in crate::segment) struct Spare<'d, S, F: Layout>(Box<MaybeUninit<super::Phase<'d, S, (), F>>>);

impl<'d, S, F: Layout> Spare<'d, S, F> {
    fn try_new() -> crate::Result<Self> {
        Ok(Self(
            BoxExt::try_new(MaybeUninit::uninit()).map_err(Error::Exhausted)?,
        ))
    }

    // SAFETY: the caller relinquishes the completed row's field table.
    unsafe fn prepare(
        mut self,
        input: Input<'d>,
        table: &super::Selection<F>,
    ) -> Box<super::Phase<'d, S, (), F>> {
        unsafe {
            super::prepare(self.0.as_mut_ptr(), input, table, Stream::new(), ());
            self.0.assume_init()
        }
    }

    // SAFETY: polling the worker consumed its last active payload.
    unsafe fn recycle(worker: Box<super::Phase<'d, S, (), F>>) -> Self {
        let pointer = Box::into_raw(worker).cast();
        Self(unsafe { Box::from_raw(pointer) })
    }
}

fn capture<'d, C: frames::Context, F: Capture<C>>(
    frames: &mut Frames<'d, C, F>,
    start: Cursor,
    end: usize,
    removed: usize,
) -> crate::Result<()> {
    let len = end - start.absolute;
    let slot = alloc::VecExt::try_vacant::<true>(&mut frames.values).map_err(Error::Allocation)?;
    let owned = if removed == 0 {
        start.try_own(&frames.input, len)?
    } else {
        None
    };
    frames.state = if let Some(shared) = owned {
        store::<C, F>(slot, frames.context, shared)
    } else {
        let output = alloc::VecExt::try_new(len - removed).map_err(Error::Allocation)?;
        frames::State::Copy(Replay::new(start, end, output, removed != 0))
    };
    Ok(())
}

fn store<C: frames::Context, F: Capture<C>>(
    slot: alloc::raw::Vacant<'_, F::Value>,
    context: C,
    bytes: storage::Shared,
) -> frames::State {
    slot.insert(F::bind(
        context,
        Captured {
            bytes,
            marker: marker::PhantomData,
        },
    ));
    frames::State::Array(Sequence::Delimiter)
}

fn frames<'d, C: frames::Context, F: Capture<C>>(
    frames: &mut Frames<'d, C, F>,
    budget: NonZero<usize>,
) -> crate::Result<ControlFlow<Vec<F::Value>>> {
    let mut left = budget.get();
    while let Some(budget) = NonZero::new(left) {
        let input = &mut frames.input;
        match &mut frames.state {
            frames::State::Failed(_) => break,
            frames::State::Array(seq) => {
                let (byte, start) = match seq.next(&mut frames.cursor, input, &mut left)? {
                    Poll::Pending => break,
                    Poll::Ready(None) => {
                        return Ok(ControlFlow::Break(mem::take(&mut frames.values)));
                    }
                    Poll::Ready(Some(element)) => element,
                };
                if byte == b'"' {
                    frames.state = frames::State::String {
                        start: if F::MODE == Mode::Raw {
                            start
                        } else {
                            frames.cursor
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
                    frames.state = frames::State::Compound { start, nesting };
                } else {
                    let atom = Atom::new(byte, false)?;
                    frames.state = frames::State::Atom { start, atom };
                }
            }
            frames::State::String { start, string } => {
                let (byte, advance) = frames.cursor.read(input).ok_or(Error::Invalid)?;
                let decoded = string.step(byte)?;
                if decoded.is_none() {
                    let (end, removed) = match F::MODE {
                        Mode::Raw => (frames.cursor.absolute + 1, 0),
                        Mode::Plain if string.removed() != 0 => {
                            return Err(Error::Invalid);
                        }
                        Mode::Plain | Mode::Frame => (frames.cursor.absolute, string.removed()),
                    };
                    frames.cursor.advance(advance);
                    left -= 1;
                    let start = *start;
                    capture(frames, start, end, removed)?;
                } else {
                    frames.cursor.advance(advance);
                    left -= 1;
                }
            }
            frames::State::Atom { start, atom } => {
                let (byte, advance) = frames.cursor.read(input).ok_or(Error::Invalid)?;
                if is_delimiter(byte) {
                    atom.finish::<()>()?;
                    let start = *start;
                    capture(frames, start, frames.cursor.absolute, 0)?;
                } else {
                    *atom = atom.step(byte)?;
                    frames.cursor.advance(advance);
                    left -= 1;
                }
            }
            frames::State::Compound { start, nesting } => {
                if frames.cursor.compound(input, nesting, &mut left)? {
                    let start = *start;
                    capture(frames, start, frames.cursor.absolute, 0)?;
                }
            }
            frames::State::Copy(replay) => {
                if replay.is_done() {
                    let shared = replay.try_finish()?;
                    // SAFETY: capture reserved this slot; copying preserves the exclusive values table.
                    let slot = unsafe { alloc::raw::Vacant::new(&mut frames.values) };
                    frames.state = store::<C, F>(slot, frames.context, shared);
                } else {
                    let copied = replay.try_copy(input, budget)?;
                    left -= copied.get();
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
        let input = &mut rows.input;
        let phase = ptr::addr_of_mut!(rows.state);
        match &mut rows.state {
            nested::State::Array(seq) => {
                let (byte, start) = match seq.next(&mut rows.cursor, input, &mut left)? {
                    Poll::Pending => break,
                    Poll::Ready(None) => {
                        return Ok(ControlFlow::Break(mem::take(&mut rows.values)));
                    }
                    Poll::Ready(Some(element)) => element,
                };
                let next = match byte {
                    b'{' => nested::State::Object {
                        row: nested::Row {
                            scan: Some((start, State::NameOrEnd)),
                            parts: None,
                        },
                        table: super::Selection::new(super::Table::slots()),
                    },
                    b'[' if !input.is_admitted() => nested::State::Invalid(Nesting::start(byte)?),
                    _ => return Err(Error::Invalid.into()),
                };
                // SAFETY: the active Array contains only the Copy sequence.
                unsafe { phase.write(next) };
            }
            nested::State::Invalid(nesting) => {
                if rows.cursor.compound(input, nesting, &mut left)? {
                    return Err(Error::Invalid.into());
                }
            }
            nested::State::Object { row, table } => {
                if let Some((start, state)) = &mut row.scan {
                    let last = loop {
                        if left == 0 {
                            return Ok(ControlFlow::Continue(()));
                        }
                        let last = rows.cursor.segment;
                        Object::advance::<true>(
                            state,
                            table,
                            T::Fields::declaration(T::SCHEMA),
                            input,
                            &mut rows.cursor,
                            start,
                            &mut left,
                        )?;
                        if matches!(state, State::Trailing) {
                            break last;
                        }
                    };
                    let parts = if table.retained == 0 {
                        None
                    } else {
                        Some(Split::between(
                            input,
                            start.absolute..rows.cursor.absolute,
                            start.segment,
                            last,
                        )?)
                    };
                    row.parts = parts;
                    row.scan = None;
                    alloc::VecExt::try_reserve(&mut rows.values, 1).map_err(Error::Allocation)?;
                }
                let parts = &mut row.parts;
                if let Some(split) = parts
                    && !super::transfer(split, input, &mut left)?
                {
                    break;
                }
                let slot = match rows.spare.take() {
                    Some(worker) => worker,
                    None => Spare::try_new()?,
                };
                let input = parts.take().map_or_else(Input::empty, |split| split.output);
                // SAFETY: the split is consumed and this finished row owns only its field
                // table. The vacant worker and its infallible initialization precede publication.
                unsafe {
                    ptr::write(phase, nested::State::Decoding(slot.prepare(input, table)));
                }
            }
            nested::State::Decoding(worker) => match worker.poll::<T, C, Infallible>(
                work,
                ControlFlow::Break(()),
                rows.context,
                &mut Released::new(),
            ) {
                Poll::Ready(Ok(ControlFlow::Continue(never))) => match never {},
                Poll::Pending => return Ok(ControlFlow::Continue(())),
                Poll::Ready(Ok(ControlFlow::Break(((), value)))) => {
                    // SAFETY: the completed object scan reserved this slot before starting the materializer.
                    (unsafe { alloc::raw::Vacant::new(&mut rows.values) }).insert(value);
                    // SAFETY: poll consumed the worker state. Transfer its allocation and
                    // replace the active variant before the parent regains access.
                    unsafe {
                        let worker = ptr::read(worker);
                        ptr::write(phase, nested::State::Array(Sequence::Delimiter));
                        rows.spare = Some(Spare::recycle(worker));
                    }
                    return Ok(ControlFlow::Continue(()));
                }
                Poll::Ready(Err(error)) => return Err(error),
            },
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
        self.input.release(budget)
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
            nested::State::Object { row, table } => {
                if let Some(split) = &mut row.parts
                    && split.release(budget).is_pending()
                {
                    return Poll::Pending;
                }
                super::Table::retire(&mut table.values, budget)
            }
            nested::State::Decoding(worker) => worker.release::<T>(budget),
            nested::State::Array(_) | nested::State::Invalid(_) => Poll::Ready(()),
        };
        if state.is_pending() {
            return Poll::Pending;
        }
        if Self::retire(&mut self.values, budget).is_pending() {
            return Poll::Pending;
        }
        self.input.release(budget)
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
