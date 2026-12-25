use crate::files::told::names;
use dope_sys::file::watch;
use std::{cell, hash, os::fd, rc};

/// the way to a name from the first folder on, which has none
pub(super) type Name = rc::Rc<[u8]>;

/// a name that was opened: it stands until something is said of it, or of a folder on its way
#[derive(Clone)]
pub struct Place(pub(super) rc::Rc<Stand>);

pub(super) struct Stand {
    pub(super) name: Name,
    pub(super) is_on: cell::Cell<bool>,
    marks: cell::RefCell<Vec<watch::Mark>>,
    names: rc::Rc<names::Names>,
    /// the folder that it lies in stands as long as it does
    _home: Option<Place>,
}

impl Place {
    /// one for all who open this name until it falls
    pub(super) fn new(path: &[u8], names: &rc::Rc<names::Names>, home: Option<Self>) -> Self {
        names.find(path).unwrap_or_else(|| {
            let place = Self(rc::Rc::new(Stand {
                name: path.into(),
                is_on: cell::Cell::new(true),
                marks: cell::RefCell::default(),
                names: names.clone(),
                _home: home,
            }));
            names.add(&place.0);
            place
        })
    }

    /// has nothing been said since
    #[inline]
    pub fn is_on(&self) -> bool {
        self.0.is_on.get()
    }

    /// is it a folder whose names are told of, or a file that is
    pub(super) fn is_told(&self) -> bool {
        !self.0.marks.borrow().is_empty()
    }

    /// from now on it falls when something is said of this folder or file, too
    pub fn mark(&self, at: fd::BorrowedFd<'_>, kind: watch::Kind) -> Result<(), watch::Error> {
        let mark = self.0.names.watch()?.mark(at, kind)?;
        let mut marks = self.0.marks.borrow_mut();
        if !marks.contains(&mark) {
            marks.push(mark);
            self.0.names.hang(mark, &self.0);
        }
        Ok(())
    }
}

impl Drop for Stand {
    fn drop(&mut self) {
        if self.is_on.get() {
            self.names.remove(&self.name);
        }
        for mark in self.marks.get_mut().drain(..) {
            self.names.leave(mark);
        }
    }
}

impl PartialEq for Place {
    fn eq(&self, other: &Self) -> bool {
        rc::Rc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Place {}

impl hash::Hash for Place {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        rc::Rc::as_ptr(&self.0).hash(state);
    }
}
