use core::marker::PhantomData;

use o3::{buffer::write::Sink, depot::map::ledger, mem};

use crate::http::{
    field::metadata::{
        block::{self, buffer::Prefix},
        map::record::Span,
    },
    payload::compress::dynamic::{
        Whole, field,
        insert::{self, stages::Ready, write},
        mode::Staged,
        table,
    },
};

pub struct Draft<S, T = ledger::Table<Staged>> {
    pub(super) active: ledger::Active<T>,
    scan: PhantomData<fn() -> S>,
}

impl<S, T> Draft<S, T> {
    pub(super) const fn new(active: ledger::Active<T>) -> Self {
        Self {
            active,
            scan: PhantomData,
        }
    }
}

impl<T: ledger::Access<Format = Staged>, S: write::Phase> Draft<S, T> {
    pub fn writer(&mut self) -> insert::Writer<'_, S> {
        insert::Writer::new(self.active.writer())
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<(), ledger::WriteError> {
        self.writer().write_slice(bytes)
    }
}

impl<T: ledger::Access<Format = Staged>> Draft<block::Scan, T> {
    pub(in crate::http::payload::compress::dynamic) fn begin(
        mut active: ledger::Active<T>,
    ) -> Self {
        *active.header_mut() = insert::State::default();
        Self::new(active)
    }

    pub fn prefix(&self) -> Prefix<'_, block::Scan> {
        Prefix::from_scanned(
            field::span(self.active.pending()),
            self.active.table().header().name,
        )
    }

    pub fn finish(mut self) -> Result<Draft<block::Value, T>, mem::Rejected<Self, insert::Error>> {
        if let Err(error) = self.active.seal_prefix() {
            return Err(mem::Rejected::new(self, error.into()));
        }
        let state = self.active.header_mut();
        state.proof = state.name.finish();
        Ok(Draft::new(self.active))
    }

    pub fn copy(
        mut self,
        index: usize,
    ) -> Result<Draft<block::Value, T>, mem::Rejected<Self, insert::Error>> {
        let flags = match self.active.copy_prefix(index) {
            Ok(flags) => flags,
            Err(error) => return Err(mem::Rejected::new(self, error.into())),
        };
        self.active.header_mut().proof = Whole(flags).name();
        Ok(Draft::new(self.active))
    }

    pub fn set_name(
        mut self,
        name: block::Named<'_>,
    ) -> Result<Draft<block::Value, T>, mem::Rejected<Self, insert::Error>> {
        let (first, second) = name.span().parts();
        if let Err(error) = self.active.set_prefix([first, second]) {
            return Err(mem::Rejected::new(self, error.into()));
        }
        self.active.header_mut().proof = name.proof();
        Ok(Draft::new(self.active))
    }
}

impl<T: ledger::Access<Format = Staged>> Draft<block::Value, T> {
    pub fn truncate(&mut self, len: usize) -> Result<(), insert::Error> {
        if self.active.truncate(len).map_err(insert::Error::Range)? {
            self.active.header_mut().value = block::Value::from_span(self.value());
        }
        Ok(())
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
        block::Valued::from_scanned(value, self.active.table().header().value.finish())
    }

    pub fn value_prefix(&self) -> Prefix<'_, block::Value> {
        Prefix::from_scanned(self.value(), self.active.table().header().value)
    }
}

impl<S> Draft<S> {
    pub fn discard(self) -> Ready {
        Ready::new(table::Table {
            storage: self.active.discard(),
        })
    }
}

impl Draft<block::Value> {
    pub fn commit(self) -> table::Table {
        let flags = self.active.table().header().flags();
        table::Table {
            storage: self.active.commit(flags),
        }
    }
}

impl Draft<block::Value, &mut ledger::Table<Staged>> {
    pub fn commit(self) {
        let flags = self.active.table().header().flags();
        self.active.commit(flags);
    }
}
