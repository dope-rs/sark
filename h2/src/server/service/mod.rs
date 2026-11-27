//! Synchronous handlers compiled into the canonical HTTP/2 router path.

mod handler;
mod incoming;
mod request;
mod route;

pub use handler::Handler;
#[doc(hidden)]
pub use incoming::Incoming;
pub use request::Request;
pub use route::Route;
