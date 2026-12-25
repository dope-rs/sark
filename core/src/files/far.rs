use dope::file::{self, path};
use std::{cell, rc};

/// a form that is sent from the disk: where it lies, and the file itself while somebody sends it
pub struct Far {
    pub root: rc::Rc<file::File>,
    pub path: path::Own,
    pub(super) size: u64,
    held: cell::Cell<rc::Weak<file::File>>,
}

impl Far {
    /// a file of so many bytes at the most is read into memory
    pub const NEAR: u64 = 1 << 20;

    pub const fn new(root: rc::Rc<file::File>, path: path::Own, size: u64) -> Self {
        Self {
            root,
            path,
            size,
            held: cell::Cell::new(rc::Weak::new()),
        }
    }

    /// the same place, where something else lies now
    pub(super) fn again(&self, size: u64) -> Self {
        Self::new(self.root.clone(), self.path.clone(), size)
    }

    /// the file, if it is sent to somebody already
    pub(super) fn held(&self) -> Option<rc::Rc<file::File>> {
        let file = self.held.take();
        let held = file.upgrade();
        self.held.set(file);
        held
    }

    /// one descriptor for all to whom it is sent at one time
    pub fn share(&self, file: rc::Rc<file::File>) -> rc::Rc<file::File> {
        self.held().unwrap_or_else(|| {
            self.held.set(rc::Rc::downgrade(&file));
            file
        })
    }
}
