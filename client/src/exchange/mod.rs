//! Shared HTTP request exchange state machine.

mod call;
pub(crate) mod dispatch;
pub(crate) mod net;
pub(crate) mod protocol;
pub(crate) mod request;
pub(crate) mod response;
mod retry;
pub(crate) mod reuse;

pub(crate) use call::Call;
pub(crate) use retry::Retry;
pub(crate) use reuse::Reuse;

pub(crate) type Result<T, E, M> = std::result::Result<T, crate::Failure<E, M>>;
