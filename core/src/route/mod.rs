use o3::buffer::storage;
use sark_http::request::Id;

use crate::{body, request, request::frame::proof};

mod empty;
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

use field::query;

/// Wire-level request schema shared by every transport and execution mode.
pub trait Schema: sark_http::request::Fields + Sized {
    type Query: query::Fields<Self>;
    type RawParams: RawParams;
    type Body: for<'d> body::Buffer<'d>;
    type Head: request::raw::Projection<Self>;
    type Frame: proof::Proof;
    type View<'req, 'd, O: sark_http::request::Source + 'req, B>
    where
        'd: 'req;

    /// Whether the generated handler projects the effective request
    /// authority and therefore requires compressed protocols to retain it.
    const AUTHORITY: bool = false;
}

pub trait Fields: Schema<Error = Error<Self::Identity>> {
    type Identity: Copy;
}

/// Borrowed request projection used by synchronous and duplex routes.
pub trait Project<'d, B, Ranges: Copy + 'd = ()>: Schema {
    type Error<'body>;
    fn reject<'body>(error: <Self as Project<'d, B, Ranges>>::Error<'body>) -> Reject;

    fn try_view<'req, 'body: 'req, O: sark_http::request::Source + 'req>(
        request: &'req <Self::Head as request::raw::Projection<Self>>::Data<O>,
        body: B,
    ) -> Result<Self::View<'req, 'd, O, B>, <Self as Project<'d, B, Ranges>>::Error<'body>>
    where
        'd: 'body,
        B: 'body;
}

pub trait Own<'d, I: Copy = (), R: Copy = ()>: Schema {
    type Fields;
    type Codec: body::Codec<'d>;
    type Ready;
    type Input: From<Self::Ready>;
    type Error;

    fn empty_task() -> Option<Self::Ready> {
        None
    }
    fn reject(error: <Self as Own<'d, I, R>>::Error) -> Reject;

    fn fields(
        head: <Self::Head as request::raw::Projection<Self>>::Data<storage::Shared>,
        id: Id<'d>,
    ) -> Result<Self::Fields, <Self as Own<'d, I, R>>::Error>;

    fn finish(
        fields: Self::Fields,
        body: <Self::Codec as body::Codec<'d>>::Output<I, R>,
        len: usize,
        id: Id<'d>,
    ) -> Self::Ready;

    fn buffered(
        head: <Self::Head as request::raw::Projection<Self>>::Data<storage::Shared>,
        id: Id<'d>,
        body: body::Body<
            'd,
            <Self::Codec as body::Codec<'d>>::Buffer,
            I,
            R,
            body::admit::Buffered,
            <<Self::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Parts,
        >,
    ) -> Self::Input;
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
