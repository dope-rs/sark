use crate::body::{admit, flow};
use o3::{buffer::storage, mem::slot};
use sark_http::request::{self, Id, Source};
use std::convert::Infallible;

use crate::request::{Projection, Values, frame::proof};

mod error;
mod input;
mod never;
mod reject;

pub use error::Error;
pub use input::Input;
pub use never::Never;
pub use reject::Reject;
pub mod field;
pub mod guard;
pub mod raw;

use field::query::{self, Discard};

/// Wire-level request schema shared by every transport and execution mode.
pub trait Schema: request::Fields + Sized {
    type Query: query::Fields<Self>;
    type RawParams: RawParams;
    type Body: for<'d> flow::raw::Buffer<'d>;
    type Head: Projection<Self>;
    type Frame: proof::Proof;
    type View<'req, 'd, O: Source + 'req, B>
    where
        'd: 'req;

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
    type Codec: flow::raw::Codec<'d>;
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
        body: slot::Occupied<'_, flow::raw::Receiver<'d, Self::Codec, I, R, admit::Finished, A>>,
        part: <Self::Codec as flow::raw::Codec<'d>>::Part,
        id: Id<'d>,
    ) -> Self::Ready;
}

pub trait RawParams: Copy {
    type Captures;

    /// Canonically sorted request path-field names.
    const PATH_NAMES: &'static [&'static [u8]];
}

/// Raw path fields constructed directly from a trusted route match.
pub trait Params: RawParams {
    fn from_match(captures: Self::Captures) -> Self;
}

impl RawParams for () {
    type Captures = ();
    const PATH_NAMES: &'static [&'static [u8]] = &[];
}

impl Schema for () {
    const SCALAR_QUERY: bool = true;
    type Head = Values<()>;
    type Query = Discard;
    type RawParams = ();
    type Body = ();
    type Frame = proof::Maybe;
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
        body: slot::Occupied<'_, flow::raw::Receiver<'d, Self::Codec, I, R, admit::Finished, A>>,
        _: (),
        _: Id<'d>,
    ) {
        drop(body);
    }
}
