//! Cooperative JSON decoding over independently retained transport segments.

use o3::buffer::storage::Shared;
use std::{convert::Infallible, marker, mem, num::NonZero, ops::ControlFlow, task::Poll};

use o3::{
    alloc,
    base::marker::ThreadBound,
    buffer::{resident, segments},
    mem::slot,
};
use sark_http::request;

mod atom;
mod cursor;
mod document;
pub mod frames;
mod input;
mod nested;
mod raw;
mod scanner;
mod state;

pub(crate) use atom::Atom;
use cursor::Cursor;
pub use document::{
    Document, admitted::Admitted, project::Project, release::Release, value::Value,
};
pub use nested::{Nested, release};
use scanner::{Prepared, Scanning, Selection};
pub(crate) use state::ValueKind;
use state::{Capture, State, Stored, is_delimiter, is_overlap};

/// Bytes examined by one task poll before it yields to the application plane.
pub const DEFAULT_STEP_BUDGET: NonZero<usize> = NonZero::<usize>::MIN.saturating_add(4 * 1024 - 1);

#[derive(Clone, Copy, Eq, PartialEq)]
enum End {
    Allowed,
    Forbidden,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Order {
    Unordered,
    Ordered,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Projection {
    None,
    Scalar,
    Bytes,
    Frame,
    /// A compound value consumed by another segmented decoder. Its transport
    /// owners must stay split instead of being coalesced at field boundaries.
    Segments,
}

#[derive(Clone, Copy)]
pub struct Field<'a> {
    name: &'a [u8],
    projection: Projection,
}

impl<'a> Field<'a> {
    #[must_use]
    pub const fn new(name: &'a [u8], mode: Projection) -> Self {
        Self {
            name,
            projection: mode,
        }
    }
}

/// Implemented by generated owned JSON values.
pub trait Decode<C: Copy = ()>: Sized {
    type State<'d>: Materialize<'d, Self>;

    const ORDER: Order;

    fn fields<'d>() -> &'d [Field<'d>];

    fn start<'d>(document: Document<'d>, context: C) -> Self::State<'d>;

    /// Retires input-sized collections before this completed value is dropped.
    /// Generated implementations visit array elements within the budget. A
    /// fixed-schema value's scalar fields and user-defined Drop are not split.
    fn release(&mut self, budget: &mut usize) -> Poll<()>;
}

/// Selects the generated value whose fields retain one exact request identity.
pub trait IntoRequest: Decode {
    type Request<'d>: Decode<request::Id<'d>>;
}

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

pub enum Outcome<'d, S, T> {
    Pending(S),
    Ready(T),
    Failed(crate::parsing::Error<'d>),
}

/// A materialized value retained until its source owners finish bounded release.
pub struct Ready<'d, T> {
    value: Result<T, crate::parsing::Error<'d>>,
    release: Release<'d>,
}

impl<'d, T> Ready<'d, T> {
    #[must_use]
    pub fn new(value: T, document: Document<'d>) -> Self {
        Self {
            value: Ok(value),
            release: document.release(),
        }
    }

    #[must_use]
    pub fn try_new(value: Result<T, crate::parsing::Error<'d>>, document: Document<'d>) -> Self {
        Self {
            value,
            release: document.release(),
        }
    }
}

// SAFETY: Pending returns owner unchanged; terminal extraction consumes its exact fields.
unsafe impl<'d, T> Materialize<'d, T> for Ready<'d, T> {
    fn step<'a>(
        mut owner: slot::Occupied<'a, Self>,
        budget: NonZero<usize>,
    ) -> Outcome<'d, slot::Occupied<'a, Self>, T> {
        let mut left = budget.get();
        if owner.get_mut().release.retire(&mut left).is_pending() {
            return Outcome::Pending(owner);
        }
        match raw::ready(owner) {
            Ok(value) => Outcome::Ready(value),
            Err(error) => Outcome::Failed(error),
        }
    }

    fn release(&mut self, budget: &mut usize) -> Poll<()> {
        self.release.retire(budget)
    }
}

/// Failure to allocate the initial decoder state.
#[repr(u8)]
#[derive(Clone, Copy, Debug)]
pub enum Create {
    Exhausted,
    Overflow,
}

impl From<alloc::Error> for Create {
    fn from(error: alloc::Error) -> Self {
        match error {
            alloc::Error::Exhausted => Self::Exhausted,
            alloc::Error::Overflow => Self::Overflow,
        }
    }
}

const _: () = assert!(mem::size_of::<Create>() == 1);

/// Failure to transfer one retained input owner into a streaming decoder.
#[derive(Debug)]
pub enum PushError {
    Complete,
    Length {
        len: usize,
        add: usize,
    },
    Segments {
        current: segments::Count,
        add: segments::Count,
    },
    Allocation(alloc::Error),
}

/// Resumable decoder. Input, replay, field lookup, and owner release work are
/// charged to the caller-provided budget. Its driver brand cannot be widened even
/// when the scanner owns every input segment.
///
/// Error retirement charges input owners, field slots, and array elements.
/// Fixed-schema scalar destruction and allocation metadata are constant work;
/// an arbitrary user-provided materializer or destructor must uphold its own
/// cooperative work contract. Dropping a decoder cancels it immediately.
#[repr(C)]
pub struct Decoder<'d, T: Decode<C>, C: Copy = (), E = (), W = Infallible> {
    phase: Phase<'d, T::State<'d>, E>,
    context: C,
    bytes: usize,
    chunks: segments::Count,
    marker: marker::PhantomData<fn() -> (T, W)>,
    bound: ThreadBound,
}

#[repr(u8)]
enum Phase<'d, S, E, Scan = Scanning<'d>> {
    Empty = 0,
    Scan(Scan) = 1,
    Preparing(Prepared<'d>, E) = 2,
    Start(Document<'d>, E) = 3,
    Build(S, E) = 4,
    Release {
        release: Release<'d>,
        error: Option<crate::parsing::Error<'d>>,
    } = 5,
    ReleaseBuild(S, E) = 6,
}

impl<'d, T: Decode> Decoder<'d, T> {
    pub fn new<I, O>(owners: I) -> crate::Result<Self>
    where
        I: IntoIterator<Item = O>,
        I::IntoIter: ExactSizeIterator,
        Shared<resident::State<'d>>: From<O>,
    {
        let fields = T::fields();
        let input = input::Input::new(owners)?;
        let values = Selection::try_values(fields).map_err(crate::Error::Allocation)?;
        let mut output = mem::MaybeUninit::uninit();
        Ok(raw::initialize::<T, (), (), Infallible>(
            slot::raw::Vacant::new(&mut output),
            input,
            fields,
            T::ORDER,
            values,
            (),
        )
        .into_inner())
    }
}

impl<'d, T: Decode<C>, C: Copy> Decoder<'d, T, C> {
    pub fn try_feed<'a>(
        context: C,
        output: slot::raw::Vacant<'a, Decoder<'d, T, C, Infallible, ()>>,
    ) -> Result<slot::Occupied<'a, Decoder<'d, T, C, Infallible, ()>>, Create> {
        let fields = T::fields();
        let input = input::Input::empty();
        let values = Selection::try_values(fields)?;
        Ok(raw::initialize::<T, C, Infallible, ()>(
            output,
            input,
            fields,
            T::ORDER,
            values,
            context,
        ))
    }

    /// Allocation failure leaves the admitted input unchanged.
    #[doc(hidden)]
    pub fn try_admitted(input: &mut Admitted<'d>, context: C) -> crate::Result<Box<Self>> {
        let fields = T::fields();
        let values = Selection::try_values(fields).map_err(crate::Error::Allocation)?;
        let mut output: Box<mem::MaybeUninit<Self>> =
            alloc::BoxExt::try_new(mem::MaybeUninit::uninit()).map_err(crate::Error::Exhausted)?;
        let input = mem::replace(&mut input.input, input::Input::empty());
        let initialized = raw::initialize::<T, C, (), Infallible>(
            slot::raw::Vacant::new(output.as_mut()),
            input,
            fields,
            T::ORDER,
            values,
            context,
        );
        drop(initialized.into_uninit());
        // SAFETY: initialize wrote every field in this exact allocation.
        Ok(unsafe { output.assume_init() })
    }

    /// Builds from exact retained payload owners.
    #[doc(hidden)]
    pub fn try_scoped<'a, I: Copy, R: Copy>(
        segments: Option<segments::raw::Data<'d, I, R>>,
        context: C,
        output: slot::raw::Vacant<'a, Self>,
    ) -> Result<slot::Occupied<'a, Self>, Create> {
        let fields = T::fields();
        let input = match segments {
            Some(segments) => input::Input::try_new(segments)?,
            None => input::Input::empty(),
        };
        let values = Selection::try_values(fields)?;
        Ok(raw::initialize::<T, C, (), Infallible>(
            output,
            input,
            fields,
            T::ORDER,
            values,
            context,
        ))
    }

    pub fn close<'a>(
        owner: slot::Occupied<'a, Decoder<'d, T, C, Infallible, ()>>,
    ) -> slot::Occupied<'a, Self> {
        raw::close(owner)
    }
}

impl<'d, T: Decode<C>, C: Copy> Decoder<'d, T, C, Infallible, ()> {
    pub fn try_push<I: Copy, R: Copy>(
        &mut self,
        segment: Option<segments::raw::Data<'d, I, R>>,
    ) -> Result<(), o3::mem::Rejected<Option<segments::raw::Data<'d, I, R>>, PushError>> {
        match &mut self.phase {
            Phase::Scan(scan) => scan.input.push(segment),
            _ => Err(o3::mem::Rejected::new(segment, PushError::Complete)),
        }
    }
    pub fn try_push_page<'a, N: o3::buffer::raw::Length>(
        &mut self,
        input: o3::buffer::raw::Input<
            (
                Option<segments::raw::Data<'d>>,
                o3::base::Either<
                    o3::buffer::storage::NonEmpty<Shared<resident::State<'d>>>,
                    o3::buffer::raw::Input<
                        o3::mem::raw::Owner<segments::ranges::raw::Header<'d>>,
                        &'a [(N, N)],
                    >,
                >,
            ),
            (NonZero<usize>, NonZero<u32>, NonZero<u32>),
        >,
    ) -> Result<
        (),
        o3::mem::Rejected<
            o3::buffer::raw::Input<
                (
                    Option<segments::raw::Data<'d>>,
                    o3::base::Either<
                        o3::buffer::storage::NonEmpty<Shared<resident::State<'d>>>,
                        o3::buffer::raw::Input<
                            o3::mem::raw::Owner<segments::ranges::raw::Header<'d>>,
                            &'a [(N, N)],
                        >,
                    >,
                ),
                (NonZero<usize>, NonZero<u32>, NonZero<u32>),
            >,
            PushError,
        >,
    > {
        match &mut self.phase {
            Phase::Scan(scan) => scan.input.push_page(input),
            _ => Err(o3::mem::Rejected::new(input, PushError::Complete)),
        }
    }
}

impl<'d, T: Decode<C>, C: Copy, E: Copy, W: Copy> Decoder<'d, T, C, E, W> {
    /// Returns original input bytes retired by scanning or scanner-error cleanup
    /// since the previous call. Materialization and cancellation retain the
    /// caller's remaining transport credit until its terminal settlement.
    pub fn take_bytes(&mut self) -> usize {
        mem::replace(&mut self.bytes, 0)
    }

    /// Returns original transport owners retired by scanning or scanner-error
    /// cleanup. Projected copies are never counted as new transport owners.
    pub fn take_chunks(&mut self) -> segments::Count {
        mem::replace(&mut self.chunks, segments::Count::EMPTY)
    }

    /// Cooperatively retires this decoder without materializing another value.
    pub fn release(&mut self, budget: &mut usize) -> Poll<()> {
        let phase = std::ptr::addr_of_mut!(self.phase);
        loop {
            let release = 'release: {
                let state = match &mut self.phase {
                    Phase::Empty => return Poll::Ready(()),
                    Phase::Scan(scan) => {
                        // SAFETY: scan is the sole active payload of this exact phase.
                        break 'release unsafe { raw::take(phase, scan) }.release();
                    }
                    Phase::Preparing(prepared, _) => {
                        // SAFETY: prepared is the sole active payload of this exact phase.
                        break 'release unsafe { raw::take(phase, prepared) }.release();
                    }
                    Phase::Start(document, _) => {
                        // SAFETY: document is the sole active payload of this exact phase.
                        break 'release unsafe { raw::take(phase, document) }.release();
                    }
                    Phase::Build(state, _) => {
                        // SAFETY: only the tag changes; this exact S remains in place.
                        unsafe { raw::cancel(phase) };
                        state
                    }
                    Phase::ReleaseBuild(state, _) => state,
                    Phase::Release { release, .. } => {
                        let done = release.retire(budget);
                        if done.is_ready() {
                            self.phase = Phase::Empty;
                        }
                        return done;
                    }
                };
                let done = Materialize::release(state, budget);
                if done.is_ready() {
                    self.phase = Phase::Empty;
                }
                return done;
            };
            self.phase = Phase::Release {
                release,
                error: None,
            };
        }
    }

    pub fn poll(
        &mut self,
        budget: NonZero<usize>,
        boundary: ControlFlow<E, W>,
    ) -> Poll<Result<ControlFlow<(E, T), W>, crate::parsing::Error<'d>>> {
        let phase = std::ptr::addr_of_mut!(self.phase);
        let mut left = budget.get();
        let mut work = budget;
        loop {
            let scan = match &mut self.phase {
                Phase::Empty => return Poll::Pending,
                Phase::ReleaseBuild(state, _) => {
                    if Materialize::release(state, &mut left).is_ready() {
                        self.phase = Phase::Empty;
                    }
                    return Poll::Pending;
                }
                Phase::Release { release, error } => {
                    let (done, released) = release.drain(&mut left);
                    (self.bytes, self.chunks) = released.add(self.bytes, self.chunks);
                    if done.is_pending() {
                        return Poll::Pending;
                    }
                    let error = error.take();
                    self.phase = Phase::Empty;
                    return match error {
                        Some(error) => Poll::Ready(Err(error)),
                        None => Poll::Pending,
                    };
                }
                Phase::Build(state, end) => {
                    // SAFETY: state is the exact active payload; its owner survives Pending.
                    return unsafe { raw::materialize(phase, state, *end, work) };
                }
                Phase::Start(document, end) => {
                    let end = *end;
                    // SAFETY: document is the sole active payload of this exact phase.
                    let document = unsafe { raw::take(phase, document) };
                    self.phase = Phase::Build(T::start(document, self.context), end);
                    continue;
                }
                Phase::Preparing(prepared, end) => {
                    let progress = prepared.step(left);
                    let released = prepared.stream.drain();
                    match progress {
                        Ok(Poll::Pending) => {
                            (self.bytes, self.chunks) = released.add(self.bytes, self.chunks);
                            return Poll::Pending;
                        }
                        Err(error) => {
                            // SAFETY: prepared is the active payload and is consumed once.
                            let release = unsafe { raw::take(phase, prepared) }.release();
                            (self.bytes, self.chunks) = released.add(self.bytes, self.chunks);
                            self.phase = Phase::Release {
                                release,
                                error: Some(error.into()),
                            };
                            return Poll::Pending;
                        }
                        Ok(Poll::Ready(remaining)) => {
                            let end = *end;
                            // SAFETY: prepared is the active payload and is consumed once.
                            let prepared = unsafe { raw::take(phase, prepared) };
                            let document = prepared.document;
                            (self.bytes, self.chunks) = released.add(self.bytes, self.chunks);
                            let Some(remaining) = NonZero::new(remaining) else {
                                self.phase = Phase::Start(document, end);
                                return Poll::Pending;
                            };
                            self.phase = Phase::Build(T::start(document, self.context), end);
                            work = remaining;
                        }
                    }
                    continue;
                }
                Phase::Scan(scan) => scan,
            };
            match scan.step(budget, boundary) {
                Ok(Poll::Ready((ControlFlow::Break(end), remaining))) => {
                    // SAFETY: scan is the active payload; only this transition consumes it.
                    let prepared = Prepared::new(unsafe { raw::take(phase, scan) });
                    self.phase = Phase::Preparing(prepared, end);
                    left = remaining;
                }
                Ok(Poll::Pending) => {
                    let released = scan.stream.drain();
                    (self.bytes, self.chunks) = released.add(self.bytes, self.chunks);
                    return Poll::Pending;
                }
                Ok(Poll::Ready((ControlFlow::Continue(wait), _))) => {
                    let released = scan.stream.drain();
                    (self.bytes, self.chunks) = released.add(self.bytes, self.chunks);
                    return Poll::Ready(Ok(ControlFlow::Continue(wait)));
                }
                Err(error) => {
                    let released = scan.stream.drain();
                    // SAFETY: scan is the active payload; only this transition consumes it.
                    let release = unsafe { raw::take(phase, scan) }.release();
                    (self.bytes, self.chunks) = released.add(self.bytes, self.chunks);
                    self.phase = Phase::Release {
                        release,
                        error: Some(error.into()),
                    };
                    return Poll::Pending;
                }
            }
        }
    }
}
