use o3::buffer::{resident, segments::Shape, storage};
use sark_http::request::Id;

use crate::{
    body::{self, admit::{Retention, Stream}},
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

pub trait TaskBuild<'d>: Sized {
    type Part;
    type Output;
    type StepError: core::fmt::Debug;

    fn finish_input(&mut self, _: usize) {}

    fn poll(
        &mut self,
        budget: core::num::NonZero<usize>,
        input: crate::manifold::stream::Boundary,
    ) -> body::Step<Self::Part, Self::StepError>;

    fn finish(self, part: Self::Part) -> Self::Output;
    fn reject(error: Self::StepError) -> Reject;
}

pub trait Push<'d>: TaskBuild<'d> {
    type Error;

    fn observe<C: Copy, S: Copy, O: crate::life::Observer<C, S>>(
        error: &Self::Error,
        observer: &mut O,
    );

    fn reject_push(error: Self::Error) -> Reject;

    fn push(
        &mut self,
        input: o3::buffer::segments::Shape<o3::buffer::resident::Shared<'d>>,
    ) -> Result<(), Self::Error>;
}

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

pub trait Mode: sealed::Mode + Sized {
    type Native<T>;
    const STREAM: Stream;

    fn streaming() -> Option<Self>;
    fn into_native<T>(self, value: T) -> Self::Native<T>;
    fn from_native<T>(value: Self::Native<T>) -> T;
    fn native_mut<T>(value: &mut Self::Native<T>) -> (Self, &mut T);
}

#[derive(Debug)]
pub struct Streaming;

#[derive(Debug)]
pub enum Buffered {}

impl Mode for Streaming {
    type Native<T> = T;
    const STREAM: Stream = Stream::Streaming;

    fn streaming() -> Option<Self> {
        Some(Self)
    }

    fn into_native<T>(self, value: T) -> T {
        value
    }

    fn from_native<T>(value: T) -> T {
        value
    }

    fn native_mut<T>(value: &mut T) -> (Self, &mut T) {
        (Self, value)
    }
}

impl Mode for Buffered {
    type Native<T> = core::convert::Infallible;
    const STREAM: Stream = Stream::Buffered;

    fn streaming() -> Option<Self> {
        None
    }

    fn into_native<T>(self, _: T) -> core::convert::Infallible {
        match self {}
    }

    fn from_native<T>(value: core::convert::Infallible) -> T {
        match value {}
    }

    fn native_mut<T>(value: &mut core::convert::Infallible) -> (Self, &mut T) {
        match *value {}
    }
}

mod sealed {
    pub trait Mode {}
    impl Mode for super::Streaming {}
    impl Mode for super::Buffered {}
}

pub trait Own: Schema<Body: body::Policy<Decoder = ()>> {
    type Mode: Mode;
    type Ready<'d>;
    type Input<'d>: From<Self::Ready<'d>>;
    type Error<'d>;
    type TaskBuilder<'d>: TaskBuild<'d, Output = Self::Ready<'d>>;
    type Receiver<'d>: body::Build<'d, Output: Into<Self::Input<'d>>>;

    fn empty_task<'d>() -> Option<Self::Ready<'d>> { None }
    fn reject<'d>(error: <Self as Own>::Error<'d>) -> Reject;

    fn buffered<'d>(
        head: <Self::Head as request::raw::Projection<Self>>::Data<storage::Shared>,
        id: Id<'d>,
        body: body::Body<Shape<resident::Shared<'d>>>,
    ) -> Self::Input<'d>;

    fn start_task<'d>(
        head: <Self::Head as request::raw::Projection<Self>>::Data<storage::Shared>,
        id: Id<'d>,
        body: body::Body<Shape<resident::Shared<'d>>>,
    ) -> Result<Self::TaskBuilder<'d>, <Self as Own>::Error<'d>>;

    fn start_stream<'d>(
        head: <Self::Head as request::raw::Projection<Self>>::Data<storage::Shared>,
        id: Id<'d>,
    ) -> Result<Self::TaskBuilder<'d>, <Self as Own>::Error<'d>>;

    fn start_receive<'d>(
        head: <Self::Head as request::raw::Projection<Self>>::Data<storage::Shared>,
        id: Id<'d>,
        open: body::admit::Track<body::admit::Open>,
    ) -> Result<Self::Receiver<'d>, <Self as Own>::Error<'d>>;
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

