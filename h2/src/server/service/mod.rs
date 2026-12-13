//! Synchronous handlers compiled into the canonical HTTP/2 router path.

use crate::server::Connection;
use o3::buffer::segments;
use std::convert::Infallible;

mod incoming;
mod request;
mod sealed;

pub use incoming::Incoming;
pub use request::Request;
pub use sealed::route::Route;

type Fields = super::RequestHead<Request>;
type BytesBody<'d> = segments::raw::Data<'d, Infallible, Infallible>;
