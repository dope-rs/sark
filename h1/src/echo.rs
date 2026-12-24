use std::cell;

/// a body that stands in the window, whole and without a frame
pub(crate) struct Echo<'a> {
    body: &'a [u8],
    is_out: cell::Cell<bool>,
}

impl<'a> Echo<'a> {
    pub(crate) const fn new(body: &'a [u8]) -> Self {
        Self {
            body,
            is_out: cell::Cell::new(false),
        }
    }

    /// goes back if it is this one that is asked for
    pub(crate) fn take(&self, bytes: &[u8]) -> Option<u64> {
        use std::ptr::eq;
        self.is_out.set(eq(self.body, bytes));
        self.is_out.get().then_some(bytes.len() as u64)
    }

    /// the size of a body that goes back
    pub(crate) fn size(&self) -> Option<usize> {
        self.is_out.get().then_some(self.body.len())
    }
}
