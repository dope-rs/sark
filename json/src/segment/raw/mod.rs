use std::{
    convert::Infallible,
    marker,
    mem::{self, ManuallyDrop, MaybeUninit},
    num::NonZero,
    ops::ControlFlow,
    ptr,
    task::Poll,
};

use o3::{
    alloc::{self, VecExt as _},
    base::{Either, marker::ThreadBound},
    buffer::{self, segments, storage},
    mem::{Rejected, slot},
};

use crate::{
    Error, parsing,
    segment::{
        self, Decode, Decoder, Document, Layout, Outcome, Page, PushError, Ready, Release,
        input::{Input, Position, Split},
        scanner::{self, Prepared, Released, Scanning},
        state,
    },
};

mod arrays;
mod input;
mod table;
pub(super) use arrays::Spare;
pub(super) use table::{Selection, Table};

/// # Safety
/// Pending must return the exact initialized owner supplied to step.
/// Ready and Failed must consume that owner and leave no surviving slot loan.
pub unsafe trait Materialize<'d, T>: Sized {
    fn step<'a>(
        owner: slot::Occupied<'a, Self>,
        budget: NonZero<usize>,
    ) -> Outcome<'d, slot::Occupied<'a, Self>, T>;

    /// Retains pending owners until their budgeted retirement is complete.
    fn release(&mut self, budget: &mut usize) -> Poll<()>;
}

// SAFETY: Pending returns owner unchanged; terminal extraction consumes its exact fields.
unsafe impl<'d, T, F: Layout> Materialize<'d, T> for Ready<'d, T, F> {
    fn step<'a>(
        mut owner: slot::Occupied<'a, Self>,
        budget: NonZero<usize>,
    ) -> Outcome<'d, slot::Occupied<'a, Self>, T> {
        let mut left = budget.get();
        if owner.get_mut().release.retire(&mut left).is_pending() {
            return Outcome::Pending(owner);
        }
        let mut vacant = owner.into_uninit();
        let ptr = vacant.get_mut().as_mut_ptr();
        // SAFETY: Ready owns exactly these two fields, its release is complete.
        let value = unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*ptr).release));
            ptr::read(ptr::addr_of!((*ptr).value))
        };
        match value {
            Ok(value) => Outcome::Ready(value),
            Err(error) => Outcome::Failed(error),
        }
    }

    fn release(&mut self, budget: &mut usize) -> Poll<()> {
        self.release.retire(budget)
    }
}

#[repr(u8)]
pub(super) enum Phase<'d, S, E, F: Layout, Scan = Scanning<'d, F>, Prepare = Prepared<'d, F>> {
    Empty = 0,
    Scan(Scan) = 1,
    Preparing(Prepare, E) = 2,
    Start(Document<'d, F>, E) = 3,
    Build(S, E) = 4,
    Release {
        release: Release<'d, F>,
        error: Option<parsing::Error<'d>>,
    } = 5,
    ReleaseBuild(S, E) = 6,
}

impl<'d, S, E: Copy, F: Layout> Phase<'d, S, E, F> {
    pub(super) fn release<T>(&mut self, budget: &mut usize) -> Poll<()>
    where
        S: Materialize<'d, T>,
    {
        let phase = ptr::from_mut(self);
        loop {
            let release = 'release: {
                let state = match self {
                    Phase::Empty => return Poll::Ready(()),
                    Phase::Scan(scan) => {
                        // SAFETY: scan is the sole active payload of this exact phase.
                        break 'release unsafe { take(phase, scan) }.release();
                    }
                    Phase::Preparing(prepared, _) => {
                        // SAFETY: prepared is the sole active payload of this exact phase.
                        break 'release unsafe { take(phase, prepared) }.release();
                    }
                    Phase::Start(document, _) => {
                        // SAFETY: document is the sole active payload of this exact phase.
                        break 'release unsafe { take(phase, document) }.release();
                    }
                    Phase::Build(state, _) => {
                        // SAFETY: only the tag changes; this exact S remains in place.
                        unsafe { cancel(phase) };
                        state
                    }
                    Phase::ReleaseBuild(state, _) => state,
                    Phase::Release { release, .. } => {
                        let done = release.retire(budget);
                        if done.is_ready() {
                            *self = Phase::Empty;
                        }
                        return done;
                    }
                };
                let done = Materialize::release(state, budget);
                if done.is_ready() {
                    *self = Phase::Empty;
                }
                return done;
            };
            *self = Phase::Release {
                release,
                error: None,
            };
        }
    }

    pub(super) fn poll<T, C: Copy, W: Copy>(
        &mut self,
        budget: NonZero<usize>,
        boundary: ControlFlow<E, W>,
        context: C,
        credit: &mut Released,
    ) -> Poll<segment::Progress<'d, E, T, W>>
    where
        T: Decode<C, State<'d> = S, Fields = F>,
        S: Materialize<'d, T>,
    {
        let phase = ptr::from_mut(self);
        let mut left = budget.get();
        let mut work = budget;
        loop {
            let scan = match self {
                Phase::Empty => return Poll::Pending,
                Phase::ReleaseBuild(state, _) => {
                    if Materialize::release(state, &mut left).is_ready() {
                        *self = Phase::Empty;
                    }
                    return Poll::Pending;
                }
                Phase::Release { release, error } => {
                    if release.drain(&mut left, credit).is_pending() {
                        return Poll::Pending;
                    }
                    let error = error.take();
                    *self = Phase::Empty;
                    return match error {
                        Some(error) => Poll::Ready(Err(error)),
                        None => Poll::Pending,
                    };
                }
                Phase::Build(state, end) => {
                    // SAFETY: state is the exact active payload; its owner survives Pending.
                    return unsafe { materialize(phase, state, *end, work) };
                }
                Phase::Start(document, end) => {
                    let end = *end;
                    // SAFETY: document is the sole active payload of this exact phase.
                    let document = unsafe { take(phase, document) };
                    *self = Phase::Build(T::start(document, context), end);
                    continue;
                }
                Phase::Preparing(prepared, end) => {
                    let progress = prepared.step::<T, C>(left);
                    credit.append(prepared.stream.drain());
                    match progress {
                        Ok(Poll::Pending) => return Poll::Pending,
                        Err(error) => {
                            // SAFETY: prepared is the active payload and is consumed once.
                            let release = unsafe { take(phase, prepared) }.release();
                            *self = Phase::Release {
                                release,
                                error: Some(error.into()),
                            };
                            return Poll::Pending;
                        }
                        Ok(Poll::Ready(rest)) => {
                            let end = *end;
                            // SAFETY: prepared is the active payload and is consumed once.
                            let prepared = unsafe { take(phase, prepared) };
                            let document = prepared.document;
                            let Some(rest) = NonZero::new(rest) else {
                                *self = Phase::Start(document, end);
                                return Poll::Pending;
                            };
                            *self = Phase::Build(T::start(document, context), end);
                            work = rest;
                        }
                    }
                    continue;
                }
                Phase::Scan(scan) => scan,
            };
            match scan.step(F::declaration(T::SCHEMA), budget, boundary) {
                Ok(Poll::Ready((ControlFlow::Break(end), rest))) => {
                    // SAFETY: scan is the active payload; only this transition consumes it.
                    let scan = unsafe { take(phase, scan) };
                    let table = ManuallyDrop::new(scan.object.selection);
                    // SAFETY: the phase is empty and the consumed scan relinquishes its table.
                    unsafe { prepare(phase, scan.input, &table, scan.stream, end) };
                    left = rest;
                }
                Ok(Poll::Pending) => {
                    credit.append(scan.stream.drain());
                    return Poll::Pending;
                }
                Ok(Poll::Ready((ControlFlow::Continue(wait), _))) => {
                    credit.append(scan.stream.drain());
                    return Poll::Ready(Ok(ControlFlow::Continue(wait)));
                }
                Err(error) => {
                    let released = scan.stream.drain();
                    // SAFETY: scan is the active payload; only this transition consumes it.
                    let release = unsafe { take(phase, scan) }.release();
                    credit.append(released);
                    *self = Phase::Release {
                        release,
                        error: Some(error.into()),
                    };
                    return Poll::Pending;
                }
            }
        }
    }
}

const fn tag(phase: Phase<'_, (), (), segment::Fields<0>, (), ()>) -> u8 {
    let phase = ManuallyDrop::new(phase);
    // SAFETY: repr(u8) places the initialized discriminant in the first byte.
    unsafe { *ptr::from_ref(&phase).cast::<u8>() }
}

#[repr(C)]
struct Payload<V, E = ()> {
    tag: u8,
    value: V,
    end: E,
}

// SAFETY: phase is vacant and disjoint from the table. The caller gives up the
// source fields without dropping them. Each repr(u8) variant has C field order.
unsafe fn prepare<'d, S, E, F: Layout>(
    phase: *mut Phase<'d, S, E, F>,
    input: Input<'d>,
    table: &Selection<F>,
    stream: scanner::Stream,
    end: E,
) {
    let target = phase.cast::<Payload<Prepared<'d, F>, E>>();
    unsafe {
        (&raw mut (*target).value.document.input).write(input);
        ptr::copy_nonoverlapping(&table.values, &raw mut (*target).value.document.fields, 1);
        (&raw mut (*target).value.plan).write(Some(scanner::Plan::default()));
        (&raw mut (*target).value.stream).write(stream);
        (&raw mut (*target).value.retained).write(table.retained);
        (&raw mut (*target).end).write(end);
        (&raw mut (*target).tag).write(const { tag(Phase::Preparing((), ())) });
    }
}

pub(super) fn initialize<'a, 'd, T: Decode<C>, C: Copy, E, W>(
    mut output: slot::Vacant<'a, Decoder<'d, T, C, E, W>>,
    input: Input<'d>,
    context: C,
) -> slot::Occupied<'a, Decoder<'d, T, C, E, W>> {
    let decoder = output.get_mut().as_mut_ptr();
    // SAFETY: Payload has the Scan variant's C field order. Publication follows initialization.
    unsafe {
        let phase = ptr::addr_of_mut!((*decoder).phase);
        let scan = ptr::addr_of_mut!((*phase.cast::<Payload<Scanning<'d, T::Fields>>>()).value);
        ptr::addr_of_mut!((*scan).input).write(input);
        ptr::addr_of_mut!((*scan).cursor).write(segment::Cursor::new());
        ptr::addr_of_mut!((*scan).object.state).write(state::State::Leading);
        let table = ptr::addr_of_mut!((*scan).object.selection);
        ptr::addr_of_mut!((*table).retained).write(0);
        ptr::addr_of_mut!((*table).next).write(0);
        ptr::addr_of_mut!((*table).values).write(Table::slots());
        ptr::addr_of_mut!((*table).comma).write(false);
        ptr::addr_of_mut!((*scan).stream).write(scanner::Stream::new());
        phase.cast::<u8>().write(const { tag(Phase::Scan(())) });
        ptr::addr_of_mut!((*decoder).context).write(context);
        ptr::addr_of_mut!((*decoder).credit).write(Released::new());
        ptr::addr_of_mut!((*decoder).marker).write(marker::PhantomData);
        ptr::addr_of_mut!((*decoder).bound).write(ThreadBound::NEW);
        slot::raw::Init::assume_init(output)
    }
}

pub(super) fn boxed<'d, T: Decode<C>, C: Copy>(
    input: &mut segment::Admitted<'d>,
    context: C,
) -> crate::Result<Box<Decoder<'d, T, C>>> {
    let mut output: Box<_> =
        alloc::BoxExt::try_new(MaybeUninit::uninit()).map_err(Error::Exhausted)?;
    let entry = initialize(
        slot::Vacant::new(output.as_mut()),
        mem::replace(&mut input.input, Input::empty()),
        context,
    );
    entry.into_uninit();
    // SAFETY: initialize wrote every field in this unchanged allocation.
    Ok(unsafe { output.assume_init() })
}

pub(super) fn close<'a, 'd, T: Decode<C>, C: Copy>(
    owner: slot::Occupied<'a, Decoder<'d, T, C, Infallible, ()>>,
) -> slot::Occupied<'a, Decoder<'d, T, C>> {
    const {
        assert!(
            mem::size_of::<Phase<'d, T::State<'d>, Infallible, T::Fields>>()
                == mem::size_of::<Phase<'d, T::State<'d>, (), T::Fields>>()
        );
        assert!(
            mem::align_of::<Phase<'d, T::State<'d>, Infallible, T::Fields>>()
                == mem::align_of::<Phase<'d, T::State<'d>, (), T::Fields>>()
        );
    }
    let mut vacant = ManuallyDrop::new(owner.into_uninit());
    let value = vacant.get_mut().as_mut_ptr().cast::<Decoder<'d, T, C>>();
    // SAFETY: both zero-sized tokens have alignment one. repr(C) Decoder and the
    // repr(u8) variants have identical layouts. Open inhabits only Empty, Scan,
    // or Release, which contain neither token and remain valid without writes.
    unsafe { slot::raw::Adopt::occupied(value) }
}

const _: () = {
    assert!(mem::size_of::<()>() == 0);
    assert!(mem::size_of::<Infallible>() == 0);
    assert!(mem::align_of::<()>() == 1);
    assert!(mem::align_of::<Infallible>() == 1);
};

// SAFETY: value is the active payload of phase, borrowed by the matching arm.
unsafe fn take<S, E, T, F: Layout>(phase: *mut Phase<'_, S, E, F>, value: &mut T) -> T {
    let value = unsafe { ptr::read(value) };
    unsafe { ptr::write(phase, Phase::Empty) };
    value
}

// SAFETY: Build and ReleaseBuild carry the same ordered (S, E) fields.
unsafe fn cancel<S, E, F: Layout>(phase: *mut Phase<'_, S, E, F>) {
    unsafe {
        phase
            .cast::<u8>()
            .write(const { tag(Phase::ReleaseBuild((), ())) })
    };
}

// SAFETY: state is the exact Build payload; the parent is inaccessible during step.
unsafe fn materialize<'d, S: Materialize<'d, T>, T, E, W, F: Layout>(
    phase: *mut Phase<'d, S, E, F>,
    state: &mut S,
    end: E,
    budget: NonZero<usize>,
) -> Poll<segment::Progress<'d, E, T, W>> {
    let value = ptr::from_mut(state).cast::<MaybeUninit<S>>();
    let owner = unsafe { slot::raw::Adopt::occupied(value.cast()) };
    let output = match S::step(owner, budget) {
        Outcome::Pending(owner) => {
            owner.into_uninit();
            return Poll::Pending;
        }
        Outcome::Ready(value) => Poll::Ready(Ok(ControlFlow::Break((end, value)))),
        Outcome::Failed(error) => Poll::Ready(Err(error)),
    };
    unsafe { ptr::write(phase, Phase::Empty) };
    output
}

pub(super) fn try_new<'d, I: Copy, R: Copy>(
    source: segments::raw::Data<'d, I, R>,
) -> Result<Input<'d>, alloc::Error> {
    let (_, count, parts) = source.measure::<false>();
    let parts = parts.get() as usize;
    let extra = count.get() as usize - parts;
    let mut input = Input {
        parts: Vec::try_new(parts)?,
        extra: Vec::try_new(extra)?,
        ..Input::empty()
    };
    input::extend(&mut input, Some(source));
    Ok(input)
}

pub(super) fn push<'d, I: Copy, R: Copy>(
    table: &mut Input<'d>,
    source: Option<segments::raw::Data<'d, I, R>>,
) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, R>>, PushError>> {
    let Some(source) = source else {
        return Ok(());
    };
    let (_, count, parts) = source.measure::<false>();
    if let Err(error) = input::reserve(table, source.len(), count, parts) {
        return Err(Rejected::new(Some(source), error));
    }
    input::extend(table, Some(source));
    Ok(())
}

pub(super) fn push_page<'a, 'd, N: buffer::raw::Length>(
    table: &mut Input<'d>,
    input: Page<'a, 'd, N>,
) -> Result<(), Rejected<Page<'a, 'd, N>, PushError>> {
    let &(bytes, count, parts) = input.as_parts().1;
    if let Err(error) = input::reserve(table, bytes, count, parts) {
        return Err(Rejected::new(input, error));
    }
    let ((source, last), _) = input.into_parts();
    input::extend(table, source);
    match last {
        Either::Left(owner) => input::plain(table, owner.into_storage()),
        Either::Right(input) => {
            let (owner, spans) = input.into_parts();
            // SAFETY: Part::freeze gives this page a range group only for two or more entries.
            let (first, rest) = unsafe { spans.split_at_unchecked(1) };
            let extent = |&(start, end): &(N, N)| {
                (
                    start.into_usize() as u32,
                    (end.into_usize() - start.into_usize()) as u32,
                )
            };
            let start = table.len;
            let spans = input::write_spans(table, extent(&first[0]), rest.iter().map(extent));
            input::group(table, owner, spans, start);
        }
    }
    Ok(())
}

pub(super) fn transfer<'d>(
    split: &mut Split<'d>,
    source: &Input<'d>,
    budget: &mut usize,
) -> crate::Result<bool> {
    while split.next != split.end && *budget != 0 {
        input::append(split, source)?;
        *budget -= 1;
    }
    Ok(split.next == split.end)
}

pub(super) fn copy<'a>(
    mut position: Position,
    input: &'a Input<'_>,
    mut bytes: &'a [u8],
    len: NonZero<usize>,
) -> crate::Result<storage::Shared> {
    let mut output = Vec::try_new(len.get()).map_err(Error::Allocation)?;
    let mut target = output.spare_capacity_mut();
    loop {
        let take = target.len().min(bytes.len());
        let (head, tail) = target.split_at_mut(take);
        head.write_copy_of_slice(&bytes[..take]);
        if tail.is_empty() {
            break;
        }
        target = tail;
        let (view, last) = position.tail(input, 0).ok_or(Error::Invalid)?;
        bytes = view.as_slice();
        position = position.next(last);
    }
    // SAFETY: VecExt::try_new admitted an exact allocation; all of its bytes have been written.
    unsafe { output.set_len(len.get()) };
    storage::Shared::try_from(&mut output).map_err(Error::Exhausted)
}
