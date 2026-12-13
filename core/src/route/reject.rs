use std::convert::Infallible;

use crate::http::payload::response::status::Code;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Reject {
    BadRequest,
    Internal,
    Unavailable,
    PayloadTooLarge,
}

impl Reject {
    pub const fn status(self) -> Code {
        match self {
            Self::BadRequest => Code::BAD_REQUEST,
            Self::Internal => Code::INTERNAL_SERVER_ERROR,
            Self::Unavailable => Code::SERVICE_UNAVAILABLE,
            Self::PayloadTooLarge => Code::PAYLOAD_TOO_LARGE,
        }
    }
}

impl From<Infallible> for Reject {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}
