use o3::depot::map::ledger;

use crate::http::payload::compress::dynamic::{Field, mode, table};

pub mod buffer;
mod draft;
mod query;

pub use draft::Draft;
pub use query::Query;

pub struct Journal(ledger::Pair<mode::Direct>);

pub struct Commit<'table>(ledger::Commit<'table, mode::Direct>);

impl Commit<'_> {
    pub fn fields(&self) -> impl DoubleEndedIterator<Item = Field<'_>> {
        self.0.fields().map(Field::stored)
    }

    pub fn apply(self) {
        self.0.apply();
    }

    pub fn rollback(self) {
        self.0.rollback();
    }
}

impl Journal {
    pub fn new(table: table::Table<mode::Direct>, pending: buffer::Storage) -> Self {
        Self(ledger::Pair::new(table.storage, pending.0))
    }

    pub fn capacity(&self) -> usize {
        self.0.capacity()
    }

    pub fn set_limit(&mut self, limit: usize) {
        self.0.set_limit(limit);
    }

    pub fn draft(&mut self) -> Draft<'_> {
        Draft(self.0.draft())
    }

    pub fn apply(&mut self) {
        self.0.apply();
    }

    pub fn discard(&mut self) {
        self.0.discard();
    }
}

const _: () = {
    assert!(size_of::<Commit<'_>>() == 2 * size_of::<usize>());
    assert!(size_of::<Journal>() == 2 * size_of::<usize>());
    assert!(size_of::<ledger::Failure>() == 3 * size_of::<usize>());
    assert!(size_of::<ledger::Error>() == 3 * size_of::<usize>());
};
