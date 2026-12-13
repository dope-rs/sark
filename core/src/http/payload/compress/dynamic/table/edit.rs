use o3::depot::map::ledger;

use crate::http::payload::compress::dynamic::{insert, mode};

pub struct Edit<'a, M: mode::Kind>(&'a mut ledger::Table<M>);

impl<'a, M: mode::Kind> Edit<'a, M> {
    pub(in crate::http::payload::compress::dynamic) const fn new(
        table: &'a mut ledger::Table<M>,
    ) -> Self {
        Self(table)
    }

    pub fn set_limit(&mut self, limit: usize) {
        self.0.set_limit(limit);
    }
}

impl Edit<'_, mode::Staged> {
    pub fn entry_count(&self) -> usize {
        self.0.len()
    }

    pub fn reject(&mut self) {
        self.0.reject();
    }

    pub fn duplicate(&mut self, index: usize) -> Result<(), insert::Error> {
        self.0.duplicate(index)?;
        Ok(())
    }
}

const _: () = {
    assert!(size_of::<Edit<'_, mode::Direct>>() == size_of::<usize>());
    assert!(size_of::<Edit<'_, mode::Staged>>() == size_of::<usize>());
};
