use o3::{depot::map::ledger, mem::Rejected};

use crate::http::{
    field::metadata::block,
    payload::compress::dynamic::{Field, insert, mode},
};

pub mod delta;
mod edit;
mod view;

pub use edit::Edit;
pub use view::View;

pub struct Table<M: mode::Kind = mode::Staged> {
    pub(super) storage: ledger::Table<M>,
}

impl<M: mode::Kind> Table<M> {
    pub fn entry_count(&self) -> usize {
        self.storage.len()
    }

    pub fn current_size(&self) -> usize {
        self.storage.size()
    }

    pub fn max_size(&self) -> usize {
        self.storage.limit()
    }

    pub fn capacity(&self) -> usize {
        self.storage.capacity()
    }

    pub fn field(&self, index: usize) -> Option<Field<'_>> {
        self.view().field(index)
    }

    pub const fn view(&self) -> View<'_, M> {
        View::new(&self.storage)
    }

    pub fn edit(&mut self) -> Edit<'_, M> {
        Edit::new(&mut self.storage)
    }
}

impl Table<mode::Direct> {
    /// Returns the size of up to `count` newest resident entries, including entry overhead.
    pub fn newest_size(&self, count: usize) -> usize {
        self.storage.newest_size(count)
    }
}

impl Table<mode::Staged> {
    pub fn try_begin(
        &mut self,
    ) -> Result<insert::Draft<block::Scan, &mut ledger::Table<mode::Staged>>, ledger::Capacity>
    {
        let active = ledger::Active::try_begin(&mut self.storage).map_err(Rejected::discard)?;
        Ok(insert::Draft::begin(active))
    }
}

const _: () = {
    assert!(core::mem::size_of::<Table<mode::Direct>>() == core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Table<mode::Staged>>() == core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Option<Table<mode::Direct>>>() == core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Option<Table<mode::Staged>>>() == core::mem::size_of::<usize>());
};
