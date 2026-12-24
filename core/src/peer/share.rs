use std::{cell, rc};

/// a part of the pile until it is dropped
#[derive(Debug)]
#[must_use]
pub struct Share {
    pub(super) sum: rc::Rc<cell::Cell<u64>>,
    pub(super) need: u64,
}

impl Drop for Share {
    fn drop(&mut self) {
        self.sum.set(self.sum.get() - self.need);
    }
}
