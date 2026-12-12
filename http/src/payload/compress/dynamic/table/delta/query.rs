use crate::{
    field::metadata::map::record::{Entry, Match},
    payload::compress::dynamic::{
        hash,
        table::delta::{self, Draft},
    },
};

pub struct Query<'a, 'field, 'table> {
    draft: &'a mut Draft<'table>,
    probe: hash::Probe<'field>,
}

impl<'a, 'field, 'table> Query<'a, 'field, 'table> {
    pub(super) fn new(draft: &'a mut Draft<'table>, field: Entry<'field>) -> Self {
        Self {
            probe: draft.table.probe(field),
            draft,
        }
    }

    pub fn staged_exact(&self, first: usize) -> Option<usize> {
        let field = self.probe.field();
        let [_, tag] = self.probe.digest().tags();
        delta::raw::newest(
            self.draft.pending,
            [field.name, field.value],
            tag,
            first,
            self.draft.change.staged as usize,
        )
    }

    pub fn staged_name(&self, first: usize) -> Option<usize> {
        self.draft.staged(self.probe.needle(), first)
    }

    pub fn base_exact(&self, first: usize) -> Option<usize> {
        let table = &*self.draft.table;
        table
            .view()
            .exact(self.probe, first, self.draft.change.base_len(table))
    }

    pub fn base_name(&self, first: usize) -> Option<usize> {
        self.draft.base(self.probe.needle(), first)
    }

    pub fn both_index(&self) -> Match<usize> {
        if let Some(exact) = self.staged_exact(0) {
            return Match {
                exact: Some(exact),
                name: Some(exact),
            };
        }
        let name = self.staged_name(0);
        let pending = &*self.draft.pending;
        let exact = self
            .base_exact(0)
            .and_then(|relative| self.draft.change.relative(pending, relative));
        let name = match name {
            Some(name) => Some(name),
            None => match exact {
                Some(exact) => Some(exact),
                None => self
                    .base_name(0)
                    .and_then(|relative| self.draft.change.relative(pending, relative)),
            },
        };
        Match { exact, name }
    }

    pub fn exact_index(&self) -> Option<usize> {
        match self.staged_exact(0) {
            Some(relative) => Some(relative),
            None => self
                .draft
                .change
                .relative(self.draft.pending, self.base_exact(0)?),
        }
    }

    pub fn try_insert<const NAME: bool>(&mut self) -> Result<(), delta::Failure> {
        let Draft {
            table,
            pending,
            change,
        } = &mut *self.draft;
        let (entry, room) = delta::Insertion::new(&self.probe, table.max_size())?;
        let next = change.evict(table, pending, room);
        let size = entry.size;
        delta::raw::append::<NAME>(pending, entry)?;
        *change = next.added(size);
        Ok(())
    }

    pub fn try_admit(&mut self, oldest: delta::Position) -> Result<(), delta::Error> {
        let Draft {
            table,
            pending,
            change,
        } = &mut *self.draft;
        let (entry, room) = delta::Insertion::new(&self.probe, table.max_size())?;
        let next = change.try_evict(table, pending, room, oldest)?;
        let size = entry.size;
        delta::raw::append::<true>(pending, entry)?;
        *change = next.added(size);
        Ok(())
    }

    pub const fn field(&self) -> Entry<'field> {
        self.probe.field()
    }
}
