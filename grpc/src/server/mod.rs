use crate::protocol::section;
use o3::buffer::{resident, storage::Shared};
use o3::depot::index::set;
use sark_h2::conn::machine;
use sark_http::field::metadata::{block::Plan, section::rules::RejectPush};

pub mod call;
pub mod config;
pub mod input;
pub mod output;
pub mod runtime;
mod sealed;

pub(in crate::server) use sealed::Lease;
pub use sealed::bank::Bank;

type Marked = set::State<config::Call, usize, 3>;

type Connection<'d, E, S = ()> =
    machine::Connection<'d, Plan, section::Plan<S>, Shared<resident::State<'d>>, RejectPush, E>;
