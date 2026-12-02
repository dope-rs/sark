use sark_http::payload::fixed;

use crate::wire::Failure;

pub enum Rejection<'d> {
    Close(fixed::Body<'d>),
    Failed(Failure),
}

impl Rejection<'static> {
    pub fn cold(
        error: sark_http::h1::head::Error<core::convert::Infallible, core::convert::Infallible>,
    ) -> Self {
        use sark_http::h1::{codec::canned, field::syntax, head::Error};
        match error {
            Error::Storage(cause) => {
                Self::Failed(Failure::Input(crate::wire::InputError::Storage(cause)))
            }
            Error::Syntax(
                syntax::Error::TooLarge | syntax::Error::TooMany | syntax::Error::TooLong,
            )
            | Error::Length { .. }
            | Error::Fields { .. } => Self::Close(canned::PAYLOAD_TOO_LARGE),
            _ => Self::Close(canned::BAD_REQUEST),
        }
    }
}

impl<'d> From<Failure> for Rejection<'d> {
    fn from(error: Failure) -> Self {
        Self::Failed(error)
    }
}

impl From<core::convert::Infallible> for Rejection<'static> {
    fn from(never: core::convert::Infallible) -> Self {
        match never {}
    }
}

impl<'d> From<fixed::Body<'d>> for Rejection<'d> {
    fn from(body: fixed::Body<'d>) -> Self {
        Self::Close(body)
    }
}
