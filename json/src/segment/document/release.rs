use std::task::Poll;

use crate::segment::{Document, scanner::Released};

/// Completed input and field projections that can only be released.
#[must_use = "step or release the retained owners"]
pub struct Release<'d> {
    pub(super) document: Document<'d>,
}

impl Release<'_> {
    pub fn retire(&mut self, budget: &mut usize) -> Poll<()> {
        self.document.retire(budget)
    }

    pub(in crate::segment) fn drain(
        &mut self,
        budget: &mut usize,
        credit: &mut Released,
    ) -> Poll<()> {
        self.document.drain::<true>(budget, credit)
    }
}
