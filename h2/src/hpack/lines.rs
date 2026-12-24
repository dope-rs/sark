use crate::hpack;
use sark::{pack, reply};
use std::cell;

/// constant lines that have rows
pub(crate) struct Lines<const MOST: usize> {
    lines: [cell::Cell<Option<&'static reply::Line>>; MOST],
    names: [cell::Cell<hpack::Name>; MOST],
}

impl<const MOST: usize> Default for Lines<MOST> {
    fn default() -> Self {
        Self {
            lines: [const { cell::Cell::new(None) }; MOST],
            names: [const { cell::Cell::new(hpack::Name::NONE) }; MOST],
        }
    }
}

impl<const MOST: usize> Lines<MOST> {
    #[inline(always)]
    pub(super) fn find(&self, line: &'static reply::Line) -> Option<u8> {
        use std::ptr::NonNull;
        let line = Some(NonNull::from(line));
        let mut lines = self.lines.iter();
        let at = lines.position(|known| known.get().map(NonNull::from) == line)?;
        self.names[at].get().row()
    }

    pub(super) fn keep(
        &self,
        line: &'static reply::Line,
        name: hpack::Name,
    ) -> Result<(), pack::Full> {
        let is_free = |name: &cell::Cell<hpack::Name>| name.get() == hpack::Name::NONE;
        let at = self.names.iter().position(is_free).ok_or(pack::Full)?;
        self.lines[at].set(Some(line));
        self.names[at].set(name);
        Ok(())
    }

    /// the line that has this name has none any more
    pub(super) fn undo(&self, name: hpack::Name) -> Option<&'static reply::Line> {
        let at = self.names.iter().position(|known| known.get() == name)?;
        self.names[at].set(hpack::Name::NONE);
        self.lines[at].get()
    }

    pub(super) const fn names(&self) -> &[cell::Cell<hpack::Name>] {
        &self.names
    }
}
