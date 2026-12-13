//! Cooperative JSON decoding over independently retained transport segments.

use std::{
    convert::Infallible,
    marker,
    mem::{MaybeUninit, replace, take},
    num::NonZero,
    ops::{ControlFlow, Deref, DerefMut, Range},
    slice,
    task::{Poll, ready},
};

use o3::{
    alloc::{self, Global},
    base::marker::ThreadBound,
    buffer::{self, resident, segments, storage::Shared},
    depot::array,
    mem::Rejected,
};
use sark_http::request;

mod cursor;
mod document;
pub mod frames;
mod input;
mod nested;
mod scanner;
mod sealed;
mod state;

use crate::{
    Error,
    input::{Input as _, Name, is_whitespace},
    source::atom::{self, Atom},
};
use cursor::Cursor;
pub use document::{
    Document, admitted::Admitted, project::Project, release::Release, value::Value,
};
pub use nested::Nested;
use scanner::Released;
use state::{
    Capture, State, Stored, is_overlap,
    name::{First, member},
};

type ValueKind = atom::ValueKind<input::Position>;

#[derive(Clone, Copy, Eq, PartialEq)]
enum Sequence {
    Leading,
    First,
    Next,
    Delimiter,
    Trailing,
    Release,
}

impl Sequence {
    fn next(
        &mut self,
        cursor: &mut Cursor,
        input: &mut input::Input<'_>,
        left: &mut usize,
    ) -> crate::Result<Poll<Option<(u8, Cursor)>>> {
        while *left != 0 {
            if *self == Self::Trailing && cursor.absolute == input.len() {
                *self = Self::Release;
            }
            if *self == Self::Release {
                return Ok(input.release(left).map(|()| None));
            }
            let (byte, advance) = cursor.read(input).ok_or(Error::Invalid)?;
            let start = *cursor;
            cursor.advance(advance);
            *left -= 1;
            match (*self, byte) {
                (Self::Leading, b'[') => *self = Self::First,
                (Self::First | Self::Delimiter, b']') => *self = Self::Trailing,
                (Self::Delimiter, b',') => *self = Self::Next,
                _ if is_whitespace(byte) => {}
                (Self::First | Self::Next, _) => return Ok(Poll::Ready(Some((byte, start)))),
                _ => return Err(Error::Invalid),
            }
        }
        Ok(Poll::Pending)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Order {
    Unordered,
    Ordered,
}

#[derive(Clone, Copy)]
pub struct Field<'a> {
    name: &'a [u8],
    projection: Projection,
    index: usize,
}

impl<'a> Field<'a> {
    pub const fn new(name: &'a [u8], mode: Projection) -> Self {
        Self {
            name,
            projection: mode,
            index: 0,
        }
    }
}

/// Field lookup order with the original materializer indices.
pub struct Names<F: ?Sized> {
    order: Order,
    first: Option<First>,
    fields: F,
}

pub struct Schema<'a, const N: usize> {
    names: Names<[Field<'a>; N]>,
    prepare: [usize; N],
    count: usize,
}

impl<'a, const N: usize> Schema<'a, N> {
    pub const fn new(order: Order, mut fields: [Field<'a>; N]) -> Self {
        let mut prepare = [0; N];
        let mut count = 0;
        let mut index = 0;
        while index < N {
            let mut field = fields[index];
            field.index = index;
            if matches!(field.projection, Projection::Bytes | Projection::Frame) {
                prepare[count] = index;
                count += 1;
            }
            let mut place = index;
            if matches!(order, Order::Unordered) {
                while place != 0 && is_before(field.name, fields[place - 1].name) {
                    fields[place] = fields[place - 1];
                    place -= 1;
                }
            }
            fields[place] = field;
            index += 1;
        }
        let first = match order {
            Order::Unordered => First::new(&fields),
            Order::Ordered => None,
        };
        Self {
            names: Names {
                order,
                first,
                fields,
            },
            prepare,
            count,
        }
    }

    #[doc(hidden)]
    pub fn name<'r>(&self, input: &'r [u8], at: &mut usize) -> crate::Result<Name<'r>> {
        let name = member(input, at, &self.names.fields, self.names.first.as_ref())?;
        colon(input, at)?;
        Ok(name)
    }

    #[doc(hidden)]
    pub fn expect_prop<const I: usize>(&self, input: &[u8], at: &mut usize) -> crate::Result<()> {
        const { assert!(I < N) };
        let mut next = *at;
        input.ws(&mut next);
        if I != 0 {
            input.expect_byte(&mut next, b',')?;
            input.ws(&mut next);
        }
        let field = &self.names.fields[I];
        match member(input, &mut next, slice::from_ref(field), None)? {
            Name::Plain(bytes) if bytes == field.name => {}
            Name::Field(Some(_)) => {}
            _ => return Err(Error::Invalid),
        }
        colon(input, &mut next)?;
        *at = next;
        Ok(())
    }
}

fn colon(input: &[u8], at: &mut usize) -> crate::Result<()> {
    input.ws(at);
    input.expect_byte(at, b':')?;
    input.ws(at);
    Ok(())
}

const fn is_before(left: &[u8], right: &[u8]) -> bool {
    let mut index = 0;
    while index < left.len() && index < right.len() {
        if left[index] != right[index] {
            return left[index] < right[index];
        }
        index += 1;
    }
    left.len() < right.len()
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

#[doc(hidden)]
pub struct Entry {
    stored: Stored,
    kind: ValueKind,
}

impl Entry {
    fn original(&self) -> Option<Range<usize>> {
        match &self.stored {
            Stored::Bytes(span) | Stored::Frame(span) | Stored::Segments(span) => {
                Some(span.start.absolute..span.end)
            }
            _ => None,
        }
    }
}

type Row = array::Field<Entry>;

#[derive(Default)]
pub struct Fields<const N: usize>(array::Vec<Row, N>);

impl<const N: usize> Deref for Fields<N> {
    type Target = [Row];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<const N: usize> DerefMut for Fields<N> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// A schema declaration and its equally sized field storage.
pub trait Layout: sealed::Table {
    type Schema<'a>;

    fn declaration<'a>(schema: Self::Schema<'a>) -> &'a Names<[Field<'a>]>;
    fn preparation<'a>(schema: Self::Schema<'a>) -> &'a [usize];
}

impl<const N: usize> Layout for Fields<N> {
    type Schema<'a> = &'a Schema<'a, N>;

    fn declaration<'a>(schema: Self::Schema<'a>) -> &'a Names<[Field<'a>]> {
        &schema.names
    }

    fn preparation<'a>(schema: Self::Schema<'a>) -> &'a [usize] {
        &schema.prepare[..schema.count]
    }
}

/// Implemented by generated owned JSON values.
pub trait Decode<C: Copy = ()>: Sized {
    type Fields: Layout;
    type State<'d>: Materialize<'d, Self>;

    const SCHEMA: <Self::Fields as Layout>::Schema<'static>;

    fn start<'d>(document: Document<'d, Self::Fields>, context: C) -> Self::State<'d>;

    /// Retires input-sized collections before this completed value is dropped.
    /// Generated implementations visit array elements within the budget. A
    /// fixed-schema value's scalar fields and user-defined Drop are not split.
    fn release(&mut self, budget: &mut usize) -> Poll<()>;
}

/// Selects the generated value whose fields retain one exact request identity.
pub trait IntoRequest: Decode {
    type Request<'d>: Decode<request::Id<'d>>;
}

type Progress<'d, E, T, W> = Result<ControlFlow<(E, T), W>, crate::parsing::Error<'d>>;

pub trait Materialize<'d, T>: Sized {
    fn step(&mut self, budget: NonZero<usize>) -> Poll<Result<T, crate::parsing::Error<'d>>>;

    fn release(&mut self, budget: &mut usize) -> Poll<()>;
}

/// A materialized value retained until its source owners finish bounded release.
pub struct Ready<'d, T, F: Layout> {
    value: Poll<Result<T, crate::parsing::Error<'d>>>,
    release: Release<'d, F>,
}

impl<'d, T, F: Layout> Ready<'d, T, F> {
    #[must_use]
    pub fn new(value: T, document: Document<'d, F>) -> Self {
        Self::try_new(Ok(value), document)
    }

    #[must_use]
    pub fn try_new(value: Result<T, crate::parsing::Error<'d>>, document: Document<'d, F>) -> Self {
        Self {
            value: Poll::Ready(value),
            release: document.release(),
        }
    }
}

impl<'d, T, F: Layout> Materialize<'d, T> for Ready<'d, T, F> {
    fn step(&mut self, budget: NonZero<usize>) -> Poll<Result<T, crate::parsing::Error<'d>>> {
        ready!(self.release.retire(&mut budget.get()));
        replace(&mut self.value, Poll::Pending)
    }

    fn release(&mut self, budget: &mut usize) -> Poll<()> {
        self.release.retire(budget)
    }
}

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
    phase: sealed::Phase<'d, T::State<'d>, E, T::Fields>,
    context: C,
    credit: Released,
    marker: marker::PhantomData<fn() -> (T, W)>,
    bound: ThreadBound,
}

impl<'d, T: Decode> Decoder<'d, T> {
    pub fn new<I>(owners: I) -> crate::Result<Self>
    where
        I: IntoIterator<IntoIter: ExactSizeIterator>,
        Shared<resident::State<'d>>: From<I::Item>,
    {
        Ok(Self::scanning(input::Input::new(owners)?, ()))
    }
}

impl<'d, T: Decode<C>, C: Copy> Decoder<'d, T, C> {
    /// Allocation failure leaves the admitted input unchanged.
    #[doc(hidden)]
    pub fn try_admitted(input: &mut Admitted<'d>, context: C) -> crate::Result<Box<Self>> {
        let output = Global
            .try_box(MaybeUninit::uninit())
            .map_err(Error::Exhausted)?;
        let input = replace(&mut input.input, input::Input::empty());
        Ok(Box::write(output, Self::scanning(input, context)))
    }
}

impl<'d, T: Decode<C>, C: Copy> From<Decoder<'d, T, C, Infallible, ()>> for Decoder<'d, T, C> {
    fn from(open: Decoder<'d, T, C, Infallible, ()>) -> Self {
        Self {
            phase: open.phase.close(),
            context: open.context,
            credit: open.credit,
            marker: marker::PhantomData,
            bound: open.bound,
        }
    }
}

impl<'d, T: Decode<C>, C: Copy> Decoder<'d, T, C, Infallible, ()> {
    pub fn open(context: C) -> Self {
        Self::scanning(input::Input::empty(), context)
    }

    pub fn try_push<I: Copy, R: Copy>(
        &mut self,
        segment: Option<segments::raw::Data<'d, I, R>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, R>>, PushError>> {
        match &mut self.phase {
            sealed::Phase::Scan(scan) => sealed::push(&mut scan.input, segment),
            _ => Err(Rejected::new(segment, PushError::Complete)),
        }
    }
    pub fn try_page<'a, N: buffer::raw::Length>(
        &mut self,
        input: segments::raw::Page<'a, 'd, N>,
    ) -> Result<(), Rejected<segments::raw::Page<'a, 'd, N>, PushError>> {
        match &mut self.phase {
            sealed::Phase::Scan(scan) => sealed::push_page(&mut scan.input, input),
            _ => Err(Rejected::new(input, PushError::Complete)),
        }
    }
}

impl<'d, T: Decode<C>, C: Copy, E: Copy, W: Copy> Decoder<'d, T, C, E, W> {
    fn scanning(input: input::Input<'d>, context: C) -> Self {
        Self {
            phase: sealed::Phase::scanning(input),
            context,
            credit: Released::new(),
            marker: marker::PhantomData,
            bound: ThreadBound::NEW,
        }
    }

    /// Builds from exact retained payload owners.
    #[doc(hidden)]
    pub fn try_load<I: Copy, R: Copy>(
        segments: Option<segments::raw::Data<'d, I, R>>,
        context: C,
    ) -> Result<Self, alloc::Error> {
        let input = match segments {
            Some(segments) => sealed::try_new(segments)?,
            None => input::Input::empty(),
        };
        Ok(Self::scanning(input, context))
    }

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
