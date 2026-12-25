use crate::files::told::place;
use dope::native;
use dope_sys::file::watch;
use std::{cell, collections, rc};

/// every name that stands, and what each of them hangs on
#[derive(Default)]
pub(super) struct Names {
    /// one for all, and never closed: that would wait for the kernel
    pub(super) watch: cell::OnceCell<native::Watch>,
    /// those below a folder side by side
    stands: cell::RefCell<collections::BTreeMap<place::Name, rc::Weak<place::Stand>>>,
    marks: cell::RefCell<collections::HashMap<watch::Mark, Vec<rc::Weak<place::Stand>>>>,
}

impl Names {
    /// who tells, asked for again as long as there is none
    pub(super) fn watch(&self) -> Result<&native::Watch, watch::Error> {
        if let Some(watch) = self.watch.get() {
            return Ok(watch);
        }
        let watch = native::Watch::new()?;
        Ok(self.watch.get_or_init(|| watch))
    }

    /// the name, if it stands
    pub(super) fn find(&self, path: &[u8]) -> Option<place::Place> {
        self.stands.borrow().get(path)?.upgrade().map(place::Place)
    }

    pub(super) fn add(&self, stand: &rc::Rc<place::Stand>) {
        let (name, stand) = (stand.name.clone(), rc::Rc::downgrade(stand));
        self.stands.borrow_mut().insert(name, stand);
    }

    pub(super) fn remove(&self, path: &[u8]) {
        self.stands.borrow_mut().remove(path);
    }

    pub(super) fn hang(&self, mark: watch::Mark, stand: &rc::Rc<place::Stand>) {
        let mut marks = self.marks.borrow_mut();
        let hung = marks.entry(mark).or_insert_with(|| Vec::with_capacity(1));
        hung.push(rc::Rc::downgrade(stand));
    }

    /// one that hung there is gone; with the last of them the kernel is told
    pub(super) fn leave(&self, mark: watch::Mark) {
        let mut marks = self.marks.borrow_mut();
        let Some(hung) = marks.get_mut(&mark) else {
            return;
        };
        hung.retain(|stand| stand.strong_count() > 0);
        if hung.is_empty() {
            marks.remove(&mark);
            if let Some(watch) = self.watch.get() {
                watch.leave(mark);
            }
        }
    }

    /// a name falls, and with a folder all that lies below it
    pub(super) fn fall(&self, path: &[u8]) {
        use std::ops::Bound;
        let mut stands = self.stands.borrow_mut();
        let Some(own) = stands.remove(path) else {
            return;
        };
        let ends = [b'/', b'/' + 1].map(|end| place::Name::from([path, &[end]].concat()));
        let below = match ends {
            _ if path.is_empty() => (Bound::Unbounded, Bound::Unbounded),
            [first, last] => (Bound::Included(first), Bound::Excluded(last)),
        };
        let below = stands.extract_if(below, |_name, _stand| true);
        for stand in below.map(|(_name, stand)| stand).chain([own]) {
            if let Some(stand) = stand.upgrade() {
                stand.is_on.set(false);
            }
        }
    }

    /// one word of the kernel, perhaps of something that nobody asks for any more
    pub(super) fn take(&self, change: watch::Change<'_>, path: &mut Vec<u8>) {
        let (mark, name) = match change {
            watch::Change::Name(mark, name) => (mark, name),
            watch::Change::Own(mark) => (mark, b"".as_slice()),
            watch::Change::Lost => return self.fall(b""),
        };
        let marks = self.marks.borrow();
        let hung = marks.get(&mark).into_iter().flatten();
        for stand in hung.filter_map(rc::Weak::upgrade) {
            if !stand.is_on.get() {
                continue;
            }
            if name.is_empty() {
                self.fall(&stand.name);
                continue;
            }
            path.clear();
            path.extend_from_slice(&stand.name);
            if !path.is_empty() {
                path.push(b'/');
            }
            path.extend_from_slice(name);
            self.fall(path);
            // a file falls with what lies packed beside it
            use crate::files::Asset;
            for end in Asset::ENDS {
                if let Some(base @ [_, ..]) = path.strip_suffix(end) {
                    self.fall(base);
                }
            }
        }
    }
}
