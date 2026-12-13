use std::task::Poll;

use crate::json::segment::{Document, Layout, scanner::Released};

/// Completed input and field projections that can only be released.
#[must_use = "step or release the retained owners"]
pub struct Release<'d, F: Layout> {
    pub(super) document: Document<'d, F>,
}

impl<F: Layout> Release<'_, F> {
    pub fn retire(&mut self, budget: &mut usize) -> Poll<()> {
        self.document.retire(budget)
    }

    pub(in crate::json::segment) fn drain(
        &mut self,
        budget: &mut usize,
        credit: &mut Released,
    ) -> Poll<()> {
        self.document.drain::<true>(budget, credit)
    }
}
