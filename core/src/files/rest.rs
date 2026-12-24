use dope::file;
use std::{ops, rc};

/// what is still to be read of a file while its answer goes out
#[derive(Clone)]
pub struct Rest {
    pub file: rc::Rc<file::File>,
    pub range: ops::Range<u64>,
}

impl Rest {
    pub const fn size(&self) -> u64 {
        self.range.end - self.range.start
    }
}
