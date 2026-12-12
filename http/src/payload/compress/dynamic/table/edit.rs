use table::{
    Table,
    slot::Slot,
    state::{self, sealed},
};

use crate::payload::compress::dynamic::{ENTRY_OVERHEAD, insert, mode, table};

pub struct Edit<'a, M: mode::Kind> {
    table: &'a mut Table<M>,
}

impl<'a, M: mode::Kind> Edit<'a, M> {
    pub(in crate::payload::compress::dynamic) const fn new(table: &'a mut Table<M>) -> Self {
        Self { table }
    }
}

impl Edit<'_, mode::Direct> {
    pub fn set_limit(&mut self, limit: usize) {
        sealed::trim(&mut self.table.storage, limit);
    }
}

impl Edit<'_, mode::Staged> {
    pub fn set_limit(&mut self, limit: usize) {
        sealed::trim(&mut self.table.storage, limit);
    }

    pub fn reject(&mut self) {
        self.table.storage.state_mut().clear();
    }

    pub fn duplicate(&mut self, index: usize) -> Result<(), insert::Error> {
        let limit = self.table.max_size();
        if limit < ENTRY_OVERHEAD {
            return Err(insert::Error::Capacity {
                required: ENTRY_OVERHEAD,
                limit,
            });
        }
        let (slot, size, tail) = self.table.storage.copy::<false>(index)?;
        self.publish(slot, size, tail);
        Ok(())
    }

    pub(in crate::payload::compress::dynamic) fn publish(
        &mut self,
        slot: Slot,
        size: state::Size,
        tail: table::raw::Cursor,
    ) {
        sealed::publish(&mut self.table.storage, slot, tail, size);
    }
}

const _: () = {
    assert!(core::mem::size_of::<Edit<'static, mode::Direct>>() == core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Edit<'static, mode::Staged>>() == core::mem::size_of::<usize>());
};
