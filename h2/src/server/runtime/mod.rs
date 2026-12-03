//! Typed HTTP/2 listener topology.

use crate::conn;
use o3::depot::heap;

#[doc(hidden)]
pub mod app;
pub(in crate::server) mod input;

pub mod output;
mod plan;

pub mod startup;

pub use plan::{Plan, tasks::Tasks};

#[derive(Debug, Eq, PartialEq)]
pub enum Build<E> {
    Connection(conn::Build),
    Deadlines(heap::Error),
    App(E),
}
