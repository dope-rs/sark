mod error;
pub mod storage;
mod store;
mod timing;

/// Connection readiness authorities shared with dispatch policies.
pub mod active;
pub(in crate::server) mod lanes;

pub use error::Error;
pub use store::Store;
pub(in crate::server::runtime) use store::Io;
pub(in crate::server::runtime) use store::try_deadline;
pub use timing::Timing;

pub struct State<'r, S> {
    pub(in crate::server::runtime) storage: S,
    pub(in crate::server::runtime) active: crate::server::Lease<'r>,
}
