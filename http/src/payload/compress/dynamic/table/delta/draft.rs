use crate::{
    field::{Origin, metadata::map::record::Entry},
    payload::compress::dynamic::{
        hash, mode, table,
        table::delta::{self, buffer::Storage},
    },
};

/// Retains the original table and journal through the transaction.
pub struct Draft<'table> {
    pub(super) table: &'table mut table::Table<mode::Direct>,
    pub(super) pending: &'table mut Storage,
    pub(super) change: delta::Change,
}

const _: () = assert!(size_of::<Draft<'_>>() == 4 * size_of::<usize>());

impl<'table> Draft<'table> {
    pub fn new(
        table: &'table mut table::Table<mode::Direct>,
        pending: &'table mut Storage,
    ) -> Self {
        let change = delta::Change::new(table, pending);
        Self {
            table,
            pending,
            change,
        }
    }

    pub fn query<'a, 'field>(
        &'a mut self,
        field: Entry<'field>,
    ) -> delta::Query<'a, 'field, 'table> {
        delta::Query::new(self, field)
    }

    pub fn is_newest(&self, source: impl Origin) -> bool {
        let field = source.record();
        let newest = match self.pending.len().checked_sub(1) {
            Some(last) => delta::raw::get(self.pending, last),
            None => self.table.field(0),
        };
        newest.is_some_and(|entry| {
            entry.name.is_equal(field.name) && entry.value.is_equal(field.value)
        })
    }

    pub fn needle<'a>(&self, name: &'a [u8]) -> hash::Needle<'a> {
        self.table.needle(name)
    }

    pub fn staged(&self, needle: hash::Needle<'_>, first: usize) -> Option<usize> {
        delta::raw::newest(
            self.pending,
            [needle.name()],
            needle.tag(),
            first,
            self.change.staged as usize,
        )
    }

    pub fn base(&self, needle: hash::Needle<'_>, first: usize) -> Option<usize> {
        self.table
            .view()
            .needle(needle, first, self.change.base_len(self.table))
    }

    pub fn needle_index(&self, name: &[u8]) -> Option<usize> {
        let needle = self.needle(name);
        match self.staged(needle, 0) {
            Some(relative) => Some(relative),
            None => self.change.relative(self.pending, self.base(needle, 0)?),
        }
    }

    pub fn max_size(&self) -> usize {
        self.table.max_size()
    }

    pub fn finish(self) -> delta::raw::Commit<'table> {
        self.pending.block.header_mut().change = self.change;
        delta::raw::Commit {
            table: self.table,
            pending: self.pending,
        }
    }

    pub fn rollback(self) {
        self.pending.clear();
    }
}
