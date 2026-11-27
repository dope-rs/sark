use o3::buffer::storage;
use sark_http::request::Id;

use crate::{
    body::{self, admit::Retention},
    request,
    request::frame::proof,
};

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
    type Body: body::Policy;
    type Head: request::raw::Projection<Self>;
    type Frame: proof::Proof;

    /// Whether the generated handler projects the effective request
    /// authority and therefore requires compressed protocols to retain it.
    const AUTHORITY: bool = false;
    const BODY_RETENTION: Retention = <Self::Body as body::Policy>::RETENTION;
}

pub trait Fields: Schema<Error = Error<Self::Identity>> {
    type Identity: Copy;
}

/// Borrowed request projection used by synchronous and duplex routes.
pub trait Project: Schema {
    type Error<'req>;
    type View<'req, 'd>
    where
        'd: 'req;
    fn reject<'req>(error: <Self as Project>::Error<'req>) -> Reject;

    fn try_view<'req, 'head: 'req, 'body: 'req, 'd: 'body>(
        request: &'req <Self::Head as request::raw::Projection<Self>>::Data<&'head [u8]>,
        body: <Self::Body as body::Policy>::Ready<'body, 'd>,
    ) -> Result<Self::View<'req, 'd>, <Self as Project>::Error<'body>>;
}

pub trait Own: Schema {
    type Fields<'d>;
    type Codec<'d>: body::Codec<'d>;
    type Ready<'d>;
    type Input<'d>: From<Self::Ready<'d>>;
    type Error<'d>;

    fn empty_task<'d>() -> Option<Self::Ready<'d>> { None }
    fn reject<'d>(error: <Self as Own>::Error<'d>) -> Reject;

    fn fields<'d>(
        head: <Self::Head as request::raw::Projection<Self>>::Data<storage::Shared>,
        id: Id<'d>,
    ) -> Result<Self::Fields<'d>, <Self as Own>::Error<'d>>;

    fn finish<'d>(
        fields: Self::Fields<'d>,
        body: <Self::Codec<'d> as body::Codec<'d>>::Output,
        len: usize,
        id: Id<'d>,
    ) -> Self::Ready<'d>;

    fn buffered<'d>(
        head: <Self::Head as request::raw::Projection<Self>>::Data<storage::Shared>,
        id: Id<'d>,
        body: body::Body<'d, Self::Codec<'d>>,
    ) -> Self::Input<'d>;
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

