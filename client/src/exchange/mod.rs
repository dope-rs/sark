//! Shared HTTP request exchange state machine.

use dope_fiber::reply::{self, usage::Usage};
use net::Outcome;
use request::Kind;

pub(crate) mod backend;
pub mod capacity;
mod handle;
pub(crate) mod net;
pub(crate) mod request;
pub(crate) mod response;
mod sealed;
pub mod timeout;

pub use handle::Handle;
pub(crate) use sealed::Dispatch;
pub use sealed::stream::Stream;

type Responses<'d, D> = reply::raw::Arena<'d, Outcome<'d, D>, Usage, Outcome<'d, D>, Kind>;
