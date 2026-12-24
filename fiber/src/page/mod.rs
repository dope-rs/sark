//! what `#[sark::routes]` writes for a page that waits

mod bill;
mod debt;
mod end;
mod ends;
mod job;
pub(crate) mod outs;
mod polls;
mod pump;
mod route;

pub use bill::Bill;
pub use debt::Debt;
pub use ends::Ends;
pub use job::Job;
pub use polls::Polls;
pub use pump::Pump;
pub use route::Route;
