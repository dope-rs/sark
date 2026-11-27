//! Protocol-neutral task capabilities owned by a multiplexed application.

pub mod app;
mod error;
pub mod request;
pub mod response;

pub use error::Error;

