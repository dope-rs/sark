use dope::file;
use std::{cell, rc};

/// a form that is sent from the disk: where it lies, and the file itself while somebody sends it
pub struct Far {
    pub root: rc::Rc<file::File>,
    pub path: std::ffi::CString,
    pub how: file::How,
    pub(super) size: u64,
    held: cell::Cell<rc::Weak<file::File>>,
}

impl Far {
    pub const fn new(
        root: rc::Rc<file::File>,
        path: std::ffi::CString,
        how: file::How,
        size: u64,
    ) -> Self {
        Self {
            root,
            path,
            how,
            size,
            held: cell::Cell::new(rc::Weak::new()),
        }
    }

    /// the same place, where something else lies now
    pub(super) fn again(&self, size: u64) -> Self {
        Self::new(self.root.clone(), self.path.clone(), self.how, size)
    }

    /// the file, if it is sent to somebody already
    pub(super) fn held(&self) -> Option<rc::Rc<file::File>> {
        let file = self.held.take();
        let held = file.upgrade();
        self.held.set(file);
        held
    }

    /// one descriptor for all to whom it is sent at one time
    pub fn share(&self, file: file::File) -> rc::Rc<file::File> {
        self.held().unwrap_or_else(|| {
            let file = rc::Rc::new(file);
            self.held.set(rc::Rc::downgrade(&file));
            file
        })
    }
}
