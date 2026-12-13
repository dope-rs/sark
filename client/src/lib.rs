use dope::core::driver::{
    route::{Identity, KeyTag},
    schedule::clock::timer::delay,
};
use dope_fiber::task::{
    Fiber,
    time::{budget, sleep::Sleep},
};
use sark_core::http::method::Method;

use crate::{
    conn::connect,
    exchange::{capacity, timeout},
};
use std::{
    convert::{Infallible, identity},
    marker::PhantomData,
    num::NonZero,
    time::Duration,
};

use dope_fiber::reply::recv::attach;
use o3::alloc;
use protocol::redirect;
use sark_core::http::{field, payload::compress::inflate, uri};

pub mod channel;
pub mod config;
pub mod conn;
pub mod exchange;
pub mod process;
pub mod protocol;
pub mod reply;
pub mod session;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
#[derive(Debug)]
pub enum OriginError {
    HttpsRequiresTls,
    UnsupportedScheme,
    MissingScheme,
    AuthorityTooLong,
    Capacity,
    Port(uri::PortError),
    Allocation(alloc::Exhausted),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RequestError {
    HeaderName(field::Error),
    HeaderValue(field::Error),
    ReservedHeader,
    UnsupportedTransition,
    CrossOrigin,
}

#[derive(Debug)]
pub enum Error<E = Infallible, M = Infallible> {
    NotConnected,
    /// An established transport failed, with its stable category and any
    /// wire-defined detail preserved by [`conn::Error`].
    Transport(conn::Error<E>),
    Capacity(capacity::Error),
    Timeout(timeout::Error),
    Timer(budget::Error),
    Origin(OriginError),
    /// A transport connection could not be established.
    Connect(connect::Error<M>),
    Protocol(protocol::Error),
    Redirect(redirect::Error),
    Request(RequestError),
    Decompression(inflate::DecodeError),
    Reply(attach::Error),
}

impl<E, M> Error<E, M> {
    fn map<T, C>(
        self,
        wire: impl FnOnce(conn::Error<E>) -> conn::Error<T>,
        connect: impl FnOnce(connect::Error<M>) -> connect::Error<C>,
    ) -> Error<T, C> {
        match self {
            Self::NotConnected => Error::NotConnected,
            Self::Transport(error) => Error::Transport(wire(error)),
            Self::Capacity(error) => Error::Capacity(error),
            Self::Timeout(error) => Error::Timeout(error),
            Self::Timer(error) => Error::Timer(error),
            Self::Origin(error) => Error::Origin(error),
            Self::Connect(error) => Error::Connect(connect(error)),
            Self::Protocol(error) => Error::Protocol(error),
            Self::Redirect(error) => Error::Redirect(error),
            Self::Request(error) => Error::Request(error),
            Self::Decompression(error) => Error::Decompression(error),
            Self::Reply(error) => Error::Reply(error),
        }
    }
}

impl Error {
    /// Lifts a local failure into the caller's wire and mailbox error types.
    #[doc(hidden)]
    pub fn generalize<E, M>(self) -> Error<E, M> {
        self.map(conn::Error::generalize, connect::Error::generalize)
    }
}

impl<E> Error<E> {
    pub fn widen<M>(self) -> Error<E, M> {
        self.map(identity, connect::Error::generalize)
    }
}

/// Replay safety of a failed logical HTTP call.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
#[derive(Debug)]
pub enum Safety {
    /// No request from the logical call entered egress.
    BeforeSubmit,
    /// At least one request entered egress before the call failed.
    PossiblyCommitted,
}

impl Safety {
    pub(crate) const fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::PossiblyCommitted, _) | (_, Self::PossiblyCommitted) => Self::PossiblyCommitted,
            (Self::BeforeSubmit, Self::BeforeSubmit) => Self::BeforeSubmit,
        }
    }
}

/// A failed logical HTTP call with its cause and replay safety intact.
#[must_use = "failure cause and replay safety must be observed or propagated"]
#[derive(Debug)]
pub struct Failure<E = Infallible, M = Infallible> {
    cause: Error<E, M>,
    safety: Safety,
    attempt: NonZero<u8>,
}

impl<E, M> Failure<E, M> {
    pub const fn new(cause: Error<E, M>, safety: Safety) -> Self {
        Self {
            cause,
            safety,
            attempt: NonZero::<u8>::MIN,
        }
    }

    pub const fn cause(&self) -> &Error<E, M> {
        &self.cause
    }

    pub const fn safety(&self) -> Safety {
        self.safety
    }

    /// The dispatch attempt this failure came from, 1-based.
    ///
    /// Deadline admission may reject an attempt before submission. A backoff
    /// failure retains the preceding attempt until the next dispatch begins.
    pub const fn attempt(&self) -> u8 {
        self.attempt.get()
    }

    /// Stamps the attempt count the retry loop actually reached.
    pub fn attempted(mut self, attempt: NonZero<u8>) -> Self {
        self.attempt = attempt;
        self
    }

    pub fn into_parts(self) -> (Error<E, M>, Safety) {
        (self.cause, self.safety)
    }

    fn map<T, C>(self, cause: impl FnOnce(Error<E, M>) -> Error<T, C>) -> Failure<T, C> {
        Failure {
            cause: cause(self.cause),
            safety: self.safety,
            attempt: self.attempt,
        }
    }
}

impl Failure {
    #[doc(hidden)]
    pub fn generalize<E, M>(self) -> Failure<E, M> {
        self.map(Error::generalize)
    }
}

impl<E> Failure<E> {
    pub fn widen<M>(self) -> Failure<E, M> {
        self.map(Error::widen)
    }
}

type Covariant<T> = PhantomData<fn() -> T>;

/// Configured authority retaining the original provider borrow.
pub trait Host<'app> {
    fn host(&self) -> &'app str;
}

/// HTTP requests retaining the provider's exact response and failure owners.
/// Caller headers and bodies are bound to the configured origin. Dynamic
/// connectors admit other origins only for requests without either.
pub trait Request<'app, 'd: 'app, ID: Identity = KeyTag<0>> {
    type Error;

    fn send_with<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
    ) -> impl Fiber<'d, Output = Result<reply::Scoped<'app, 'd>, Self::Error>> + 'r;
}

pub trait Client<'app, 'd: 'app, ID: Identity = KeyTag<0>>: Request<'app, 'd, ID> {
    type Stream;

    fn sleep(&self, duration: Duration) -> Result<Sleep<'d>, delay::Error>;

    fn stream_with<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
    ) -> impl Fiber<'d, Output = Result<Self::Stream, Self::Error>> + 'r;

    fn stream<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        body: &'r [u8],
    ) -> impl Fiber<'d, Output = Result<Self::Stream, Self::Error>> + 'r {
        self.stream_with(method, path, &[], body)
    }

    fn stream_get<'r>(
        &'r self,
        path: &'r str,
    ) -> impl Fiber<'d, Output = Result<Self::Stream, Self::Error>> + 'r {
        self.stream_with(Method::GET, path, &[], &[])
    }
}

/// Requests that return the first decoded response without following redirects.
/// Transport retries retain the provider's ordinary request safety policy.
pub trait Once<'app, 'd: 'app, ID: Identity = KeyTag<0>>: Request<'app, 'd, ID> {
    fn send_once<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
    ) -> impl Fiber<'d, Output = Result<reply::Scoped<'app, 'd>, Self::Error>> + 'r;
}

/// Readiness of an installed connector and its exact registration failure.
pub trait Ready<'d> {
    type Error;

    fn connections(&self) -> usize;

    fn wait_active<'r>(&'r self) -> impl Fiber<'d, Output = Result<(), Self::Error>> + 'r;
}
