use o3::depot::map::ledger;

use crate::http::{
    field::{Origin, metadata::map::record::Entry},
    payload::compress::dynamic::{
        field, hash, mode, table,
        table::delta::{self, buffer::Storage},
    },
};

/// Retains the original table and journal through the transaction.
pub struct Draft<'table>(pub(super) ledger::Draft<'table, mode::Direct>);

const _: () = assert!(size_of::<Draft<'_>>() == 4 * size_of::<usize>());

impl<'table> Draft<'table> {
    pub fn new(
        table: &'table mut table::Table<mode::Direct>,
        pending: &'table mut Storage,
    ) -> Self {
        Self(ledger::Draft::new(&mut table.storage, &mut pending.0))
    }

    pub fn query<'a, 'field>(
        &'a mut self,
        field: Entry<'field>,
    ) -> delta::Query<'a, 'field, 'table> {
        delta::Query::new(self, field)
    }

    pub fn newest(&self, source: impl Origin) -> Option<bool> {
        let entry = self.0.newest()?;
        let field = source.record();
        Some(
            field::span(entry.prefix).is_equal(field.name)
                && field::span(entry.suffix).is_equal(field.value),
        )
    }

    pub fn probe<'a>(&self, field: Entry<'a>) -> hash::Probe<'a> {
        self.0.header().probe(field)
    }

    pub fn needle<'a>(&self, name: &'a [u8]) -> hash::Needle<'a> {
        self.0.header().needle(name)
    }

    pub fn staged(&self, needle: hash::Needle<'_>, first: usize) -> Option<usize> {
        self.0.staged([needle.name()], needle.tag(), first)
    }

    pub fn base(&self, needle: hash::Needle<'_>, first: usize) -> Option<usize> {
        self.0.base([needle.name()], needle.tag(), first)
    }

    pub fn needle_index(&self, name: &[u8]) -> Option<usize> {
        let needle = self.needle(name);
        match self.staged(needle, 0) {
            Some(relative) => Some(relative),
            None => self.0.relative(self.base(needle, 0)?),
        }
    }

    pub fn max_size(&self) -> usize {
        self.0.limit()
    }

    pub fn finish(self) -> delta::Commit<'table> {
        delta::Commit(self.0.finish())
    }

    pub fn rollback(self) {
        self.0.rollback();
    }
}
