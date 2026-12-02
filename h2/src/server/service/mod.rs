//! Synchronous handlers compiled into the canonical HTTP/2 router path.

mod incoming;
mod request;
mod route;

#[doc(hidden)]
pub use incoming::Incoming;
pub use request::Request;
pub use route::Route;
