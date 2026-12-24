//! what `#[sark::routes]` writes for a page that waits

mod end;
mod ends;
mod job;
pub(crate) mod outs;
mod polls;
mod pump;
mod route;

pub use ends::Ends;
pub use job::Job;
pub use polls::Polls;
pub use pump::Pump;
pub use route::Route;
