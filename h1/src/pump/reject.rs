use std::mem;

use o3::{alloc, buffer::write::consume};
use sark_core::http::h1::switch::Kind;

use crate::{pump::Operation, switch};

/// Exact reason retained ingress could not accept one transport transition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reject {
    Capacity {
        operation: Operation,
        cause: consume::Error,
    },
    Exhausted {
        operation: Operation,
        cause: alloc::Exhausted,
    },
    Raw(Kind),
    Switch {
        actual: switch::Mode,
        attempted: Kind,
    },
}

const _: () = {
    assert!(mem::size_of::<Reject>() <= 3 * mem::size_of::<usize>());
    assert!(!mem::needs_drop::<Reject>());
};
