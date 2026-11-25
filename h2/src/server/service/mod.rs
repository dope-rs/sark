//! Synchronous handlers compiled into the canonical HTTP/2 router path.

mod handler;
mod prepared;
mod request;
mod route;
mod selected;

pub use handler::Handler;
#[doc(hidden)]
pub use prepared::Prepared;
pub use request::Request;
pub use route::Route;
#[doc(hidden)]
pub(in crate::server) use selected::Selected;
