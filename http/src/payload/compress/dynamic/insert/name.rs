use core::{borrow::BorrowMut, ops};

use insert::{Draft, Value, draft, stages::Ready, state::Length};
use o3::mem;
use table::state;

use crate::{
    field::metadata::block::{self, buffer::Prefix},
    payload::compress::dynamic::{ENTRY_OVERHEAD, field::NAME_LEN_MASK, insert, table},
};

/// Exclusive name-writing phase of one dynamic-table insertion.
pub struct Name<T = table::Table>(Draft<T, block::Scan>);

impl<T> Name<T> {
    pub(in crate::payload::compress::dynamic) const fn new(table: T) -> Self {
        Self(Draft::new(table))
    }
}

impl<T: BorrowMut<table::Table>> Name<T> {
    pub fn prefix(&self) -> Result<Prefix<'_, block::Scan>, insert::Error> {
        let table = self.table();
        let state = &table.storage.state().insert;
        Ok(Prefix::from_scanned(
            draft::span(table, state.len.get())?,
            state.name,
        ))
    }

    pub fn finish(mut self) -> Result<Value<T>, mem::Rejected<Self, insert::Error>> {
        match self
            .0
            .table
            .borrow_mut()
            .storage
            .state_mut()
            .insert
            .finish()
        {
            Ok(()) => Ok(Value::new(self.0.table)),
            Err(error) => Err(mem::Rejected::new(self, error)),
        }
    }

    /// Replaces the pending name with a complete classified table name.
    pub fn copy(mut self, index: usize) -> Result<Value<T>, mem::Rejected<Self, insert::Error>> {
        match self.copy_name(index) {
            Ok(()) => Ok(Value::new(self.0.table)),
            Err(error) => Err(mem::Rejected::new(self, error)),
        }
    }

    pub fn set_name(
        mut self,
        name: block::Named<'_>,
    ) -> Result<Value<T>, mem::Rejected<Self, insert::Error>> {
        match self.replace_name(name) {
            Ok(()) => Ok(Value::new(self.0.table)),
            Err(error) => Err(mem::Rejected::new(self, error)),
        }
    }

    pub(super) fn copy_name(&mut self, index: usize) -> Result<(), insert::Error> {
        let table = self.0.table.borrow_mut();
        let (slot, size, tail) = table.storage.copy::<true>(index)?;
        let insert = &mut table.storage.state_mut().insert;
        insert.tail = tail;
        insert.len = Length::from_size(size);
        insert.finish_copy(slot);
        Ok(())
    }

    pub(super) fn replace_name(&mut self, name: block::Named<'_>) -> Result<(), insert::Error> {
        let bytes = name.span();
        if bytes.len() > NAME_LEN_MASK as usize {
            return Err(insert::Error::Name {
                actual: bytes.len(),
                limit: NAME_LEN_MASK as usize,
            });
        }
        let required = bytes.len() + ENTRY_OVERHEAD;
        let table = self.0.table.borrow_mut();
        let limit = table.max_size();
        if required > limit {
            return Err(insert::Error::Capacity { required, limit });
        }
        let start = table.storage.state().entries.tail();
        let parts = table.storage.parts_mut();
        let (first, second) = bytes.parts();
        let mut arena = table::raw::Buf::new(parts.arena);
        let tail = arena.write(start, first);
        parts.state.insert.tail = arena.write(tail, second);
        parts.state.insert.len = Length::from_size(state::Size::from_data(bytes.len() as u32));
        parts.state.insert.admit(name.proof());
        Ok(())
    }
}

const _: () =
    assert!(core::mem::size_of::<Name<&mut table::Table>>() == core::mem::size_of::<usize>());

impl Name {
    pub fn discard(self) -> Ready {
        Ready::new(self.0.table)
    }
}

impl<T> ops::Deref for Name<T> {
    type Target = Draft<T, block::Scan>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> ops::DerefMut for Name<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}
