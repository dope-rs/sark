use std::convert::Infallible;

use dope_core::driver::schedule::ready::node;
use dope_fiber::task::storage::fixed::schedule::queue;
use sark_http::payload::response::status::Code;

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

impl<T: Copy> From<queue::Error<T>> for Reject {
    fn from(cause: queue::Error<T>) -> Self {
        match cause {
            queue::Error::Task(node::Error::Capacity { .. }) | queue::Error::IdentityExhausted => {
                Self::Unavailable
            }
            queue::Error::Task(node::Error::ParentStale | node::Error::WakeHopCeiling { .. })
            | queue::Error::Owner(
                queue::OwnerError::Foreign { .. } | queue::OwnerError::Stale { .. },
            ) => Self::Internal,
        }
    }
}
