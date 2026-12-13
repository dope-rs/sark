use core::ops;

use o3::{depot::map::ledger, mem};

use crate::{
    field::metadata::block::{self, buffer::Prefix},
    payload::compress::dynamic::{
        field,
        insert::{self, Draft, Value, stages::Ready},
        mode::Staged,
        table,
    },
};

pub struct Name<T = ledger::Table<Staged>>(Draft<T, block::Scan>);

impl<T: ledger::Access<Format = Staged>> Name<T> {
    pub(in crate::payload::compress::dynamic) fn new(active: ledger::Active<T>) -> Self {
        Self(Draft::begin(active))
    }

    pub fn prefix(&self) -> Prefix<'_, block::Scan> {
        Prefix::from_scanned(
            field::span(self.active.pending()),
            self.active.table().header().name,
        )
    }

    pub fn finish(mut self) -> Result<Value<T>, mem::Rejected<Self, insert::Error>> {
        let result = self.finish_name();
        self.complete(result)
    }

    pub fn copy(mut self, index: usize) -> Result<Value<T>, mem::Rejected<Self, insert::Error>> {
        let result = self.copy_name(index);
        self.complete(result)
    }

    pub fn set_name(
        mut self,
        name: block::Named<'_>,
    ) -> Result<Value<T>, mem::Rejected<Self, insert::Error>> {
        let result = self.replace_name(name);
        self.complete(result)
    }

    fn complete(
        self,
        result: Result<(), insert::Error>,
    ) -> Result<Value<T>, mem::Rejected<Self, insert::Error>> {
        match result {
            Ok(()) => Ok(Value::new(self.0.active)),
            Err(error) => Err(mem::Rejected::new(self, error)),
        }
    }
}

impl Name {
    pub fn discard(self) -> Ready {
        Ready::new(table::Table {
            storage: self.0.active.discard(),
        })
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

const _: () = assert!(size_of::<Name>() == size_of::<usize>());
