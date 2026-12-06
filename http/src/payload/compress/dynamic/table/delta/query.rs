use crate::{
    field::metadata::map::record::{Entry, Match},
    payload::compress::dynamic::{
        hash,
        table::delta::{self, Draft},
    },
};

pub struct Query<'a, 'field, T: delta::raw::Source> {
    draft: &'a mut Draft<T>,
    probe: hash::Probe<'field>,
}

impl<'a, 'field, T: delta::raw::Source> Query<'a, 'field, T> {
    pub(super) fn new(draft: &'a mut Draft<T>, field: Entry<'field>) -> Self {
        Self {
            probe: draft.owner.parts().0.probe(field),
            draft,
        }
    }

    pub fn staged_exact(&self) -> impl Iterator<Item = usize> + '_ {
        let (_, pending) = self.draft.owner.parts();
        pending.exact(self.probe, self.draft.change.staged as usize)
    }

    pub fn staged_name(&self) -> impl Iterator<Item = usize> + '_ {
        let (_, pending) = self.draft.owner.parts();
        pending.needle(self.probe.needle(), self.draft.change.staged as usize)
    }

    pub fn base_exact(&self) -> impl Iterator<Item = usize> + '_ {
        let (table, _) = self.draft.owner.parts();
        table
            .view()
            .exact(self.probe, self.draft.change.base_len(table))
    }

    pub fn base_name(&self) -> impl Iterator<Item = usize> + '_ {
        self.draft.base(self.probe.needle())
    }

    pub fn both_index(&self) -> Match<usize> {
        if let Some(exact) = self.staged_exact().min() {
            return Match {
                exact: Some(exact),
                name: Some(exact),
            };
        }
        let name = self.staged_name().min();
        let (_, pending) = self.draft.owner.parts();
        let exact = self
            .base_exact()
            .min()
            .and_then(|relative| self.draft.change.relative(pending, relative));
        let name = match name {
            Some(name) => Some(name),
            None => match exact {
                Some(exact) => Some(exact),
                None => self
                    .base_name()
                    .min()
                    .and_then(|relative| self.draft.change.relative(pending, relative)),
            },
        };
        Match { exact, name }
    }

    pub fn exact_index(&self) -> Option<usize> {
        match self.staged_exact().min() {
            Some(relative) => Some(relative),
            None => {
                let (_, pending) = self.draft.owner.parts();
                self.draft
                    .change
                    .relative(pending, self.base_exact().min()?)
            }
        }
    }

    pub fn try_insert(&mut self) -> Result<(), delta::Failure> {
        let (table, pending) = self.draft.owner.parts_mut();
        let (entry, room) = delta::Insertion::new(&self.probe, table.max_size())?;
        let next = self.draft.change.evict(table, pending, room)?;
        let size = entry.size;
        delta::raw::append(pending, entry)?;
        self.draft.change = next.added(size);
        Ok(())
    }

    pub fn try_admit(&mut self, oldest: delta::Position) -> Result<(), delta::Error> {
        let (table, pending) = self.draft.owner.parts_mut();
        let (entry, room) = delta::Insertion::new(&self.probe, table.max_size())?;
        let next = self.draft.change.try_evict(table, pending, room, oldest)?;
        let size = entry.size;
        delta::raw::append(pending, entry)?;
        self.draft.change = next.added(size);
        Ok(())
    }

    pub const fn field(&self) -> Entry<'field> {
        self.probe.field()
    }
}
