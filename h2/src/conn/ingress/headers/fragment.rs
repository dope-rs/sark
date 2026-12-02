use core::ops;

use sark_http::field::metadata::block;

pub(crate) struct Fragment {
    pub(crate) start: usize,
    pub(crate) len: usize,
    pub(crate) total: usize,
    pub(crate) kind: block::Kind,
}

impl Fragment {
    pub(super) const fn range(&self) -> ops::Range<usize> {
        self.start..self.start + self.len
    }
}
