//! Shared HTTP request exchange state machine.

use dope_fiber::reply::{recv::groups, store, usage::Usage};
use net::Outcome;
use request::Kind;
use std::convert::Infallible;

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

type Delivery<T, D, M = Infallible> = Result<T, crate::Error<D, M>>;
type Responses<'d, D, P> =
    store::Arena<'d, Outcome<'d, D>, Usage, Outcome<'d, D>, Kind, false, 1, P>;
type Admission<'t, 's, 'd, T, P, const POOLED: bool> =
    groups::Registration<'t, 's, 'd, T, Usage, T, Kind, false, 1, P, POOLED>;
