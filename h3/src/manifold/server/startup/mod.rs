//! Validated H3 startup plans and their exact failures.

use dope_quic::runtime::endpoint;

use crate::manifold::server::ConfigError;

pub mod embedded;
mod plan;
pub(super) mod setup;

#[derive(Debug)]
pub enum BindError<E> {
    Application(E),
    Endpoint(endpoint::BindError),
}
pub use plan::Plan;

#[derive(Debug)]
pub enum PrepareError {
    Application(ConfigError),
    Endpoint(endpoint::PlanError),
}
