use crate::http::codec::canned;
use crate::wire::{Failure, InputError};
use core::convert::Infallible;
use dope::manifold::network::conn::Stated;
use sark_core::http::{
    h1::{field::syntax, head::Error},
    payload::fixed,
};
use sark_core::route;

#[derive(Clone, Copy)]
pub struct Reason<'d> {
    pub body: fixed::Body<'d>,
    pub cause: Stated,
}

impl<'d> Reason<'d> {
    pub const fn protocol(body: fixed::Body<'d>) -> Self {
        Self {
            body,
            cause: Stated::Protocol,
        }
    }

    pub const fn capacity(body: fixed::Body<'d>) -> Self {
        Self {
            body,
            cause: Stated::Capacity,
        }
    }

    pub(crate) const fn application(body: fixed::Body<'d>) -> Self {
        Self {
            body,
            cause: Stated::Application,
        }
    }
}

pub enum Rejection<'d> {
    Close(Reason<'d>),
    Decode(route::Reject),
    Failed(Failure),
}

impl Rejection<'_> {
    pub fn cold(error: Error<Infallible, Infallible>) -> Self {
        match error {
            Error::Syntax(
                syntax::Error::TooLarge | syntax::Error::TooMany | syntax::Error::TooLong,
            )
            | Error::Length { .. }
            | Error::Fields { .. } => Self::Close(Reason::protocol(canned::PAYLOAD_TOO_LARGE)),
            error => error.into(),
        }
    }
}

impl<E, A> From<Error<E, A>> for Rejection<'_>
where
    Failure: From<A>,
{
    fn from(error: Error<E, A>) -> Self {
        match error {
            Error::Storage(cause) => Self::Failed(Failure::Input(InputError::Storage(cause))),
            Error::Admission(cause) => Self::Failed(cause.into()),
            Error::UnsupportedTransferEncoding => {
                Self::Close(Reason::protocol(canned::NOT_IMPLEMENTED))
            }
            _ => Self::Close(Reason::protocol(canned::BAD_REQUEST)),
        }
    }
}

impl From<Failure> for Rejection<'_> {
    fn from(error: Failure) -> Self {
        Self::Failed(error)
    }
}

impl From<Infallible> for Rejection<'_> {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}

impl<'d> From<Reason<'d>> for Rejection<'d> {
    fn from(reason: Reason<'d>) -> Self {
        Self::Close(reason)
    }
}
