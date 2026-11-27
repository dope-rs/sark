use std::task::Poll;

use crate::segment::Document;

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
    ) -> (Poll<()>, crate::segment::scanner::Released) {
        self.document.drain(budget)
    }
}
