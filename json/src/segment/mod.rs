//! Cooperative JSON decoding over independently retained transport segments.

use o3::buffer::{
    segments::ranges,
    storage::{self, Shared},
};
use std::{
    convert::Infallible,
    marker,
    mem::{MaybeUninit, replace, take},
    num::NonZero,
    ops::ControlFlow,
    task::Poll,
};

use o3::{
    alloc,
    base::{Either, marker::ThreadBound},
    buffer::{self, resident, segments},
    mem::{self, Rejected, slot},
};
use sark_http::request;

mod cursor;
mod document;
pub mod frames;
mod input;
mod nested;
pub mod raw;
mod scanner;
mod state;

use crate::source::atom::{Atom, ValueKind};
use cursor::Cursor;
pub use document::{
    Document, admitted::Admitted, project::Project, release::Release, value::Value,
};
pub use nested::Nested;
use scanner::Released;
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
    type State<'d>: raw::Materialize<'d, Self>;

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

pub type Progress<'d, E, T, W> = Result<ControlFlow<(E, T), W>, crate::parsing::Error<'d>>;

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
        Self::try_new(Ok(value), document)
    }

    #[must_use]
    pub fn try_new(value: Result<T, crate::parsing::Error<'d>>, document: Document<'d>) -> Self {
        Self {
            value,
            release: document.release(),
        }
    }
}

type Page<'a, 'd, N> = buffer::raw::Input<
    (
        Option<segments::raw::Data<'d>>,
        Either<
            storage::NonEmpty<Shared<resident::State<'d>>>,
            buffer::raw::Input<mem::raw::Owner<ranges::raw::Header<'d>>, &'a [(N, N)]>,
        >,
    ),
    (NonZero<usize>, NonZero<u32>, NonZero<u32>),
>;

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

/// Charges scanning, replay, field lookup and owner retirement to each poll's budget.
/// User materializers and destructors own their work bounds. Drop cancels immediately.
#[repr(C)]
pub struct Decoder<'d, T: Decode<C>, C: Copy = (), E = (), W = Infallible> {
    phase: raw::Phase<'d, T::State<'d>, E>,
    context: C,
    credit: Released,
    marker: marker::PhantomData<fn() -> (T, W)>,
    bound: ThreadBound,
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
        let values = raw::Table::try_values(fields).map_err(crate::Error::Allocation)?;
        let mut output = MaybeUninit::uninit();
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
    ) -> Result<slot::Occupied<'a, Decoder<'d, T, C, Infallible, ()>>, alloc::Error> {
        let fields = T::fields();
        let input = input::Input::empty();
        let values = raw::Table::try_values(fields)?;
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
        let values = raw::Table::try_values(fields).map_err(crate::Error::Allocation)?;
        let output: Box<MaybeUninit<Self>> =
            alloc::BoxExt::try_new(MaybeUninit::uninit()).map_err(crate::Error::Exhausted)?;
        let input = replace(&mut input.input, input::Input::empty());
        Ok(raw::boxed::<T, C>(output, input, fields, values, context))
    }

    /// Builds from exact retained payload owners.
    #[doc(hidden)]
    pub fn try_scoped<'a, I: Copy, R: Copy>(
        segments: Option<segments::raw::Data<'d, I, R>>,
        context: C,
        output: slot::raw::Vacant<'a, Self>,
    ) -> Result<slot::Occupied<'a, Self>, alloc::Error> {
        let fields = T::fields();
        let input = match segments {
            Some(segments) => raw::try_new(segments)?,
            None => input::Input::empty(),
        };
        let values = raw::Table::try_values(fields)?;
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
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, R>>, PushError>> {
        match &mut self.phase {
            raw::Phase::Scan(scan) => raw::push(&mut scan.input, segment),
            _ => Err(Rejected::new(segment, PushError::Complete)),
        }
    }
    pub fn try_page<'a, N: buffer::raw::Length>(
        &mut self,
        input: Page<'a, 'd, N>,
    ) -> Result<(), Rejected<Page<'a, 'd, N>, PushError>> {
        match &mut self.phase {
            raw::Phase::Scan(scan) => raw::push_page(&mut scan.input, input),
            _ => Err(Rejected::new(input, PushError::Complete)),
        }
    }
}

impl<'d, T: Decode<C>, C: Copy, E: Copy, W: Copy> Decoder<'d, T, C, E, W> {
    /// Returns original input bytes retired by scanning or scanner-error cleanup
    /// since the previous call. Materialization and cancellation retain the
    /// caller's remaining transport credit until its terminal settlement.
    pub fn take_bytes(&mut self) -> usize {
        take(&mut self.credit.bytes)
    }

    /// Returns the number of original logical input chunks retired by scanning or error cleanup.
    pub fn take_chunks(&mut self) -> segments::Count {
        replace(&mut self.credit.chunks, segments::Count::EMPTY)
    }

    /// Retires the active phase within the supplied work budget.
    pub fn release(&mut self, budget: &mut usize) -> Poll<()> {
        self.phase.release::<T>(budget)
    }

    pub fn poll(
        &mut self,
        budget: NonZero<usize>,
        boundary: ControlFlow<E, W>,
    ) -> Poll<Progress<'d, E, T, W>> {
        self.phase
            .poll::<T, C, W>(budget, boundary, self.context, &mut self.credit)
    }
}
