use dope::file;
use std::{cell, collections, hash, rc};

pub(super) type Name = rc::Rc<[u8]>;
pub(super) type Dues = rc::Rc<cell::RefCell<collections::BTreeSet<Name>>>;

/// a name that is being opened, good until something is said of it or of a folder above it
#[derive(Clone)]
pub struct Due {
    /// where it is opened
    pub root: rc::Rc<file::File>,
    pub(super) name: Name,
    dues: Dues,
}

impl Due {
    /// one for all who open this name now
    pub(super) fn new(path: &[u8], dues: &Dues, root: &rc::Rc<file::File>) -> Self {
        let mut names = dues.borrow_mut();
        let name = names.get(path).cloned();
        let name = name.unwrap_or_else(|| {
            let name = Name::from(path);
            names.insert(name.clone());
            name
        });
        Self {
            root: root.clone(),
            name,
            dues: dues.clone(),
        }
    }

    /// has nothing been said of it since then
    pub(super) fn is_on(&self) -> bool {
        let names = self.dues.borrow();
        let name = names.get(&self.name);
        name.is_some_and(|name| rc::Rc::ptr_eq(name, &self.name))
    }
}

impl Drop for Due {
    fn drop(&mut self) {
        // nobody has the name any more but this one and the set
        if rc::Rc::strong_count(&self.name) == 2 && self.is_on() {
            self.dues.borrow_mut().remove(&self.name);
        }
    }
}

impl PartialEq for Due {
    fn eq(&self, other: &Self) -> bool {
        rc::Rc::ptr_eq(&self.name, &other.name)
    }
}

impl Eq for Due {}

impl hash::Hash for Due {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        rc::Rc::as_ptr(&self.name).hash(state);
    }
}
