use o3::depot::map::ledger;

use crate::http::payload::compress::dynamic::{Field, mode};

#[derive(Clone, Copy)]
pub struct View<'a, M: mode::Kind = mode::Staged>(&'a ledger::Table<M>);

impl<'a, M: mode::Kind> View<'a, M> {
    pub(in crate::http::payload::compress::dynamic) const fn new(
        table: &'a ledger::Table<M>,
    ) -> Self {
        Self(table)
    }

    pub fn field(self, index: usize) -> Option<Field<'a>> {
        Some(Field::stored(self.0.get(index)?.parts()))
    }

    pub fn entry_count(self) -> usize {
        self.0.len()
    }

    pub fn max_size(self) -> usize {
        self.0.limit()
    }

    pub fn capacity(self) -> usize {
        self.0.capacity()
    }
}

const _: () = {
    assert!(size_of::<View<'_, mode::Direct>>() == size_of::<usize>());
    assert!(size_of::<View<'_, mode::Staged>>() == size_of::<usize>());
};
