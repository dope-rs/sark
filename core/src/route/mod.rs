use crate::body::{admit, flow};
use o3::buffer::storage;
use sark_http::request::{self, Id, Source};
use std::{borrow::Borrow, convert::Infallible, marker::PhantomData, mem, ops};

use crate::request::{Projection, Values, frame::proof};

mod error;
mod input;
mod never;
mod reject;

pub use error::Error;
pub use input::Input;
pub use never::Never;
pub use reject::Reject;
pub mod fault;
pub mod field;
pub mod guard;

use field::query::{self, Discard};

/// Wire-level request schema shared by every transport and execution mode.
pub trait Schema: request::Fields + Sized {
    type Query: query::Fields<Self>;
    type RawParams: Copy;
    type Body: for<'d> flow::Buffer<'d>;
    type Head: Projection<Self>;
    type Frame: proof::Bind<Self::RawParams, Self::RawHeaders>;
    type View<'req, 'd, O: Source + 'req, B>
    where
        'd: 'req;

    /// Canonically sorted request path-field names.
    const PATH_NAMES: &'static [&'static [u8]] = &[];
    /// Whether the generated handler projects the effective request
    /// authority and therefore requires compressed protocols to retain it.
    const AUTHORITY: bool = false;
    /// Initialization, query parsing and result drop may precede admission without external effects.
    /// Values and errors must remain valid after releasing the field bytes.
    const SCALAR_QUERY: bool = false;
}

pub trait Fields: Schema<Error = Error<Self::Identity>> {
    type Identity: Copy;
}

/// Borrowed request projection used by synchronous and duplex routes.
pub trait Project<'d, B, Ranges: Copy + 'd = ()>: Schema {
    type Error<'body>;
    fn reject<'body>(error: <Self as Project<'d, B, Ranges>>::Error<'body>) -> Reject;

    fn try_view<'req, 'body: 'req, O: Source + 'req>(
        request: &'req <Self::Head as Projection<Self>>::Data<O>,
        body: B,
    ) -> Result<Self::View<'req, 'd, O, B>, <Self as Project<'d, B, Ranges>>::Error<'body>>
    where
        'd: 'body,
        B: 'body;
}

pub trait Own<'d, I: Copy = (), R: Copy = ()>: Schema {
    type Fields;
    type Codec: flow::Codec<'d>;
    type Ready;
    type Error;

    fn empty_task() -> Option<Self::Ready> {
        None
    }
    fn reject(error: <Self as Own<'d, I, R>>::Error) -> Reject;

    fn fields(
        head: <Self::Head as Projection<Self>>::Data<storage::Shared>,
        id: Id<'d>,
    ) -> Result<Self::Fields, <Self as Own<'d, I, R>>::Error>;

    fn finish<A: Copy>(
        fields: Self::Fields,
        body: impl Borrow<flow::Receiver<'d, Self::Codec, I, R, admit::Finished, A>>
        + Into<flow::Receiver<'d, Self::Codec, I, R, admit::Finished, A>>,
        part: <Self::Codec as flow::Codec<'d>>::Part,
        id: Id<'d>,
    ) -> Self::Ready;
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct PathCapture {
    start: usize,
    end: usize,
}

impl PathCapture {
    pub fn new(target: &[u8], range: ops::Range<usize>) -> Option<Self> {
        let ops::Range { start, end } = range;
        target.get(start..end)?;
        Some(Self { start, end })
    }

    pub(crate) const fn range(self) -> ops::Range<usize> {
        self.start..self.end
    }

    #[doc(hidden)]
    pub const fn mismatch(expected: &[&[u8]], actual: &[&[u8]]) -> Option<usize> {
        let mut field = 0;
        while field < expected.len() && field < actual.len() {
            if expected[field].len() != actual[field].len() {
                return Some(field);
            }
            let mut byte = 0;
            while byte < expected[field].len() {
                if expected[field][byte] != actual[field][byte] {
                    return Some(field);
                }
                byte += 1;
            }
            field += 1;
        }
        if expected.len() == actual.len() {
            None
        } else {
            Some(field)
        }
    }
}

const _: () = {
    assert!(mem::size_of::<PathCapture>() == 2 * mem::size_of::<usize>());
    assert!(!mem::needs_drop::<PathCapture>());
};

pub struct Captures<R, const N: usize> {
    pub(crate) values: [PathCapture; N],
    schema: PhantomData<fn(R) -> R>,
}

impl<R, const N: usize> Copy for Captures<R, N> {}

impl<R, const N: usize> Clone for Captures<R, N> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<R, const N: usize> From<[PathCapture; N]> for Captures<R, N> {
    fn from(values: [PathCapture; N]) -> Self {
        Self {
            values,
            schema: PhantomData,
        }
    }
}

impl Schema for () {
    const SCALAR_QUERY: bool = true;
    type Head = Values<()>;
    type Query = Discard;
    type RawParams = ();
    type Body = ();
    type Frame = proof::Plan;
    type View<'req, 'd, O: Source + 'req, B>
        = ()
    where
        'd: 'req;
}

impl<'d, 'value, V, Ranges: Copy + 'd> Project<'d, &'value mut V, Ranges> for () {
    type Error<'body> = Infallible;

    fn reject<'body>(error: <Self as Project<'d, &'value mut V, Ranges>>::Error<'body>) -> Reject {
        match error {}
    }

    fn try_view<'req, 'body: 'req, O: Source + 'req>(
        _: &'req (),
        _: &'value mut V,
    ) -> Result<
        Self::View<'req, 'd, O, &'value mut V>,
        <Self as Project<'d, &'value mut V, Ranges>>::Error<'body>,
    >
    where
        'd: 'body,
        &'value mut V: 'body,
    {
        Ok(())
    }
}

impl<'d, I: Copy, R: Copy> Own<'d, I, R> for () {
    type Fields = ();
    type Codec = ();
    type Ready = ();
    type Error = Infallible;

    fn empty_task() -> Option<Self::Ready> {
        Some(())
    }
    fn reject(error: Infallible) -> Reject {
        match error {}
    }
    fn fields(_: (), _: Id<'d>) -> Result<(), Infallible> {
        Ok(())
    }
    fn finish<A: Copy>(
        _: (),
        body: impl Borrow<flow::Receiver<'d, Self::Codec, I, R, admit::Finished, A>>
        + Into<flow::Receiver<'d, Self::Codec, I, R, admit::Finished, A>>,
        _: (),
        _: Id<'d>,
    ) {
        drop(body);
    }
}
