use crate::payload::compress::dynamic::hash;

use crate::{
    field::metadata::map::record::Entry,
    payload::compress::dynamic::table::delta::{self},
};

/// Retains the original table and journal through the transaction.
///
///
///
pub struct Draft<T: delta::raw::Source> {
    pub(super) owner: T,
    pub(super) change: delta::Change,
}

const _: () = assert!(size_of::<Draft<delta::Borrow<'_>>>() == 4 * size_of::<usize>());

impl<T: delta::raw::Source> Draft<T> {
    pub fn new(mut owner: T) -> Self {
        let (table, pending) = owner.parts_mut();
        let change = delta::Change::new(table, pending);
        Self { owner, change }
    }

    pub fn query<'a, 'field>(&'a mut self, field: Entry<'field>) -> delta::Query<'a, 'field, T> {
        delta::Query::new(self, field)
    }

    pub fn is_newest(&self, field: Entry<'_>) -> bool {
        let (table, pending) = self.owner.parts();
        let newest = match pending.len().checked_sub(1) {
            Some(last) => pending.get(last).map(|(entry, _)| entry),
            None => table.field(0),
        };
        newest.is_some_and(|entry| {
            entry.name.is_equal(field.name) && entry.value.is_equal(field.value)
        })
    }

    pub fn needle<'a>(&self, name: &'a [u8]) -> hash::Needle<'a> {
        self.owner.parts().0.needle(name)
    }

    pub fn staged<'a>(&'a self, needle: hash::Needle<'a>) -> impl Iterator<Item = usize> + 'a {
        let (_, pending) = self.owner.parts();
        pending.needle(needle, self.change.evicted.staged as usize)
    }

    pub fn base<'a>(&'a self, needle: hash::Needle<'a>) -> impl Iterator<Item = usize> + 'a {
        let (table, _) = self.owner.parts();
        let retained = match self.change.base_len(table) {
            Some(len) => len,
            None => 0,
        };
        table.view().needle(needle, retained)
    }

    pub fn needle_index(&self, name: &[u8]) -> Option<usize> {
        let needle = self.needle(name);
        match self.staged(needle).min() {
            Some(relative) => Some(relative),
            None => {
                let (_, pending) = self.owner.parts();
                self.change.relative(pending, self.base(needle).min()?)
            }
        }
    }

    pub fn max_size(&self) -> usize {
        self.owner.parts().0.max_size()
    }

    pub fn finish(self) -> delta::Commit<T> {
        delta::Commit { owner: self.owner }
    }

    pub fn rollback(mut self) -> T {
        self.owner.parts_mut().1.clear();
        self.owner
    }
}
