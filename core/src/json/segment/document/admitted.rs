use std::task::Poll;

use crate::json::segment::input::Input;

/// Immutable owners of one complete JSON compound whose grammar was admitted.
pub struct Admitted<'d> {
    pub(in crate::json::segment) input: Input<'d>,
}

impl Admitted<'_> {
    pub fn release(&mut self, budget: &mut usize) -> Poll<()> {
        self.input.release(budget)
    }
}
