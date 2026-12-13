use core::ops;

use o3::depot::map::ledger;

use crate::{
    field::metadata::{
        block::{self, buffer::Prefix},
        map::record::Span,
    },
    payload::compress::dynamic::{
        field,
        insert::{self, Draft, stages::Ready},
        mode::Staged,
        table,
    },
};

pub struct Value<T = ledger::Table<Staged>>(Draft<T, block::Value>);

impl<T: ledger::Access<Format = Staged>> Value<T> {
    pub(super) const fn new(active: ledger::Active<T>) -> Self {
        Self(Draft::new(active))
    }

    pub fn truncate(&mut self, len: usize) -> Result<(), insert::Error> {
        if self.active.truncate(len).map_err(insert::Error::Range)? {
            self.active.header_mut().value = block::Value::from_span(self.value());
        }
        Ok(())
    }

    pub fn validation(&self) -> block::Validation {
        self.active.table().header().value.finish()
    }

    pub fn named(&self) -> block::Named<'_> {
        let name = field::span(self.active.prefix());
        block::Named::from_scanned(name, self.active.table().header().proof)
    }

    fn value(&self) -> Span<'_> {
        field::span(self.active.suffix())
    }

    pub fn valued(&self) -> block::Valued<'_> {
        let value = self.value();
        block::Valued::from_scanned(value, self.validation())
    }

    pub fn value_prefix(&self) -> Prefix<'_, block::Value> {
        Prefix::from_scanned(self.value(), self.active.table().header().value)
    }
}

impl Value {
    pub fn commit(self) -> table::Table {
        let flags = self.flags();
        table::Table {
            storage: self.0.active.commit(flags),
        }
    }

    pub fn discard(self) -> Ready {
        Ready::new(table::Table {
            storage: self.0.active.discard(),
        })
    }
}

impl Value<&mut ledger::Table<Staged>> {
    pub fn commit(self) {
        let flags = self.flags();
        self.0.active.commit(flags);
    }
}

impl<T> ops::Deref for Value<T> {
    type Target = Draft<T, block::Value>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> ops::DerefMut for Value<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

const _: () = assert!(size_of::<Value>() == size_of::<usize>());
