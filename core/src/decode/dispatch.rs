use core::convert::Infallible;

use dope_core::driver::schedule::sequence;
use sark_http::{
    field::metadata::section::storage::Bytes,
    method::Method,
    payload::response::dispatch,
};

use crate::{body, manifold, request::{self, raw::{self, Projection}}, route};

pub trait Destination<'d>: Sized {
    type Output;
    type Failure;

    fn admit<Q: route::Schema, G: route::guard::Guard<A>, A>(
        self,
        raw: raw::Parsed<request::Head<Bytes, Q::Frame>, Q>,
        method: &Method,
        app: &A,
    ) -> core::ops::ControlFlow<
        Result<Self::Output, Self::Failure>,
        raw::Parsed<request::Head<Bytes, Q::Frame>, Q>,
    >;

    fn dispatch<R, A>(
        self,
        head: <<R::Request as route::Schema>::Head as Projection<R::Request>>::Data<Bytes>,
        body: <<R::Request as route::Schema>::Body as body::Policy>::Received<'d>,
        app: &A,
    ) -> Result<Self::Output, Self::Failure>
    where
        R: manifold::Route<A, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>;
}

#[derive(Debug)]
pub enum Error<E, B, I> {
    Pending,
    Busy,
    Invalid(I),
    Body(B),
    Moved,
    Encode(E),
    Sequence(sequence::Exhausted),
    Unsupported,
}

impl<E, B, I: route::Never> Error<E, B, I> {
    pub fn narrow(self) -> Error<E, B, Infallible> {
        match self {
            Self::Pending => Error::Pending,
            Self::Busy => Error::Busy,
            Self::Invalid(error) => error.never(),
            Self::Body(error) => Error::Body(error),
            Self::Moved => Error::Moved,
            Self::Encode(error) => Error::Encode(error),
            Self::Sequence(error) => Error::Sequence(error),
            Self::Unsupported => Error::Unsupported,
        }
    }
}

const _: () = assert!(core::mem::size_of::<Error<Infallible, Infallible, Infallible>>() == 1);
const _: () = assert!(
    core::mem::size_of::<Error<Infallible, body::Error, Infallible>>()
        == core::mem::size_of::<body::Error>()
);
