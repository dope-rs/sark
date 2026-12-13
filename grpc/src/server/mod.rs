use crate::FieldPlan;
use o3::buffer::{resident, storage::Shared};
use o3::depot::index::set;
use sark_core::http::field::metadata::{block::Plan, section::rules::RejectPush};
use sark_h2::conn::machine;

pub mod call;
pub mod config;
pub mod input;
pub mod output;
pub mod runtime;
mod sealed;

pub(in crate::server) use sealed::Lease;
pub use sealed::bank::Bank;

const SETS: usize = 3;
const SEMANTIC: set::Id<SETS> = set::Id::at::<0>();
const OUTPUT: set::Id<SETS> = set::Id::at::<1>();
const BLOCKED: set::Id<SETS> = set::Id::at::<2>();

type Marked = set::State<config::Call, usize, SETS>;
type Ready<'a> = set::Entry<&'a Marked, config::Call, usize, SETS>;

type Connection<'d, E, S = ()> =
    machine::Connection<'d, Plan, FieldPlan<S>, Shared<resident::State<'d>>, RejectPush, E>;
