use dope::{
    core::driver::route::{Identity, KeyTag},
    runtime::client,
};
use dope_fiber::abi;
use sark_http::method::Method;

pub mod channel;
pub mod config;
pub mod session;
pub mod dynamic;
pub(crate) mod exchange;
pub mod process;
pub mod request;
mod stream;

pub use stream::Stream;

use std::{convert::Infallible, num};

use dope_fiber::{reply::recv::attach, task::time::budget};
use o3::{alloc, depot::queue::tagged::lane};
use protocol::redirect;
use reply::detach;
use sark_http::{field, payload::compress::inflate, uri};

mod failure;
mod safety;

pub mod capacity;
pub mod conn;
pub mod connect;
pub mod protocol;
pub mod reply;
pub mod timeout;

pub use failure::Failure;
pub use safety::Safety;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
#[derive(Debug)]
pub enum OriginError {
    Lane(lane::Error<num::NonZero<u32>>),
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
    Detach(detach::Error),
}

impl<E, M> Error<E, M> {
    fn map<T, C>(
        self,
        transport: impl FnOnce(conn::Error<E>) -> conn::Error<T>,
        connect: impl FnOnce(connect::Error<M>) -> connect::Error<C>,
    ) -> Error<T, C> {
        match self {
            Self::NotConnected => Error::NotConnected,
            Self::Transport(error) => Error::Transport(transport(error)),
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
            Self::Detach(error) => Error::Detach(error),
        }
    }
}

impl<M> Error<Infallible, M> {
    /// Lifts a cause that cannot contain wire detail into a caller's exact
    /// wire error type without allocation or formatting.
    #[doc(hidden)]
    pub fn generalize<E>(self) -> Error<E, M> {
        self.map(conn::Error::generalize, std::convert::identity)
    }
}

impl<E> Error<E> {
    pub fn widen<M>(self) -> Error<E, M> {
        self.map(std::convert::identity, connect::Error::generalize)
    }
}

type Covariant<T> = std::marker::PhantomData<fn() -> T>;

pub struct Handle<'app, 'd: 'app, B: ?Sized, P> {
    port: &'app P,
    bound: client::Bound<'app, 'd, B>,
}

impl<B: ?Sized, P> Copy for Handle<'_, '_, B, P> {}

impl<B: ?Sized, P> Clone for Handle<'_, '_, B, P> {
    fn clone(&self) -> Self {
        *self
    }
}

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
    ) -> impl abi::Fiber<'d, Output = Result<reply::Scoped<'app, 'd>, Self::Error>> + 'r;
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
    ) -> impl abi::Fiber<'d, Output = Result<reply::Scoped<'app, 'd>, Self::Error>> + 'r;
}

/// Readiness of an installed connector and its exact registration failure.
pub trait Ready<'d> {
    type Error;

    fn connections(&self) -> usize;

    fn wait_active<'r>(&'r self) -> impl abi::Fiber<'d, Output = Result<(), Self::Error>> + 'r;
}
