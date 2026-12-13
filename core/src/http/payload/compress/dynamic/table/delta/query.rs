use o3::depot::map::ledger;

use crate::http::{
    field::metadata::{
        block,
        map::record::{Entry, Match},
    },
    payload::compress::dynamic::{Whole, hash, mode, table::delta::Draft},
};

pub struct Query<'a, 'field, 'table> {
    draft: &'a mut Draft<'table>,
    probe: hash::Probe<'field>,
}

impl<'a, 'field, 'table> Query<'a, 'field, 'table> {
    pub(super) fn new(draft: &'a mut Draft<'table>, field: Entry<'field>) -> Self {
        Self {
            probe: draft.probe(field),
            draft,
        }
    }

    pub fn staged_exact(&self, first: usize) -> Option<usize> {
        let field = self.probe.field();
        let [_, tag] = self.probe.digest().tags();
        self.draft.0.staged([field.name, field.value], tag, first)
    }

    pub fn staged_name(&self, first: usize) -> Option<usize> {
        self.draft.staged(self.probe.needle(), first)
    }

    pub fn base_exact(&self, first: usize) -> Option<usize> {
        let field = self.probe.field();
        let [_, tag] = self.probe.digest().tags();
        self.draft.0.base([field.name, field.value], tag, first)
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
        let exact = self
            .base_exact(0)
            .and_then(|relative| self.draft.0.relative(relative));
        let name = match name {
            Some(name) => Some(name),
            None => match exact {
                Some(exact) => Some(exact),
                None => self
                    .base_name(0)
                    .and_then(|relative| self.draft.0.relative(relative)),
            },
        };
        Match { exact, name }
    }

    pub fn exact_index(&self) -> Option<usize> {
        match self.staged_exact(0) {
            Some(relative) => Some(relative),
            None => self.draft.0.relative(self.base_exact(0)?),
        }
    }

    pub fn try_insert<const NAME: bool>(&mut self) -> Result<(), ledger::Failure> {
        let field = self.probe.field();
        let [name, exact] = self.probe.digest().tags();
        let grant =
            self.draft
                .0
                .try_append([field.name, field.value], NAME.then_some(name), exact)?;
        commit(grant, field);
        Ok(())
    }

    pub fn try_admit(&mut self, oldest: ledger::Position) -> Result<(), ledger::Error> {
        let field = self.probe.field();
        let tags = self.probe.digest().tags();
        let grant = self
            .draft
            .0
            .try_admit([field.name, field.value], tags, oldest)?;
        commit(grant, field);
        Ok(())
    }

    pub const fn field(&self) -> Entry<'field> {
        self.probe.field()
    }
}

fn commit(grant: ledger::Reservation<'_, mode::Direct>, field: Entry<'_>) {
    let mut value = block::Value::new();
    value.extend(field.value);
    let check = Whole::from_value(block::Name::classify(field.name), value);
    grant.commit(check.compact());
}
