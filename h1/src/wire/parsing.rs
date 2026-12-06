use crate::wire::{Failure, InputError};
use core::convert::Infallible;
use sark_http::{
    h1::{codec::canned, field::syntax, head::Error},
    payload::fixed,
};

pub enum Rejection<'d> {
    Close(fixed::Body<'d>),
    Failed(Failure),
}

impl Rejection<'_> {
    pub fn cold(error: Error<Infallible, Infallible>) -> Self {
        match error {
            Error::Syntax(
                syntax::Error::TooLarge | syntax::Error::TooMany | syntax::Error::TooLong,
            )
            | Error::Length { .. }
            | Error::Fields { .. } => Self::Close(canned::PAYLOAD_TOO_LARGE),
            Error::UnsupportedTransferEncoding => Self::Close(canned::BAD_REQUEST),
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
            Error::UnsupportedTransferEncoding => Self::Close(canned::NOT_IMPLEMENTED),
            _ => Self::Close(canned::BAD_REQUEST),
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

impl<'d> From<fixed::Body<'d>> for Rejection<'d> {
    fn from(body: fixed::Body<'d>) -> Self {
        Self::Close(body)
    }
}
