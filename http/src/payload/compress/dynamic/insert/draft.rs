use core::marker::PhantomData;

use o3::{buffer::write::Sink, depot::map::ledger};

use crate::{
    field::metadata::block,
    payload::compress::dynamic::{
        Whole,
        insert::{self, write},
        mode::Staged,
    },
};

pub struct Draft<T, S> {
    pub(super) active: ledger::Active<T>,
    scan: PhantomData<fn() -> S>,
}

impl<T, S> Draft<T, S> {
    pub(super) const fn new(active: ledger::Active<T>) -> Self {
        Self {
            active,
            scan: PhantomData,
        }
    }
}

impl<T: ledger::Access<Format = Staged>, S: write::Phase> Draft<T, S> {
    pub fn writer(&mut self) -> insert::Writer<'_, S> {
        insert::Writer::new(self.active.writer())
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<(), ledger::WriteError> {
        self.writer().write_slice(bytes)
    }
}

impl<T: ledger::Access<Format = Staged>> Draft<T, block::Scan> {
    pub(super) fn begin(mut active: ledger::Active<T>) -> Self {
        *active.header_mut() = insert::State::default();
        Self::new(active)
    }

    pub(super) fn finish_name(&mut self) -> Result<(), insert::Error> {
        self.active.seal_prefix()?;
        let state = self.active.header_mut();
        state.proof = state.name.finish();
        Ok(())
    }

    pub(super) fn copy_name(&mut self, index: usize) -> Result<(), insert::Error> {
        let check = Whole(self.active.copy_prefix(index)?);
        self.active.header_mut().proof = check.name();
        Ok(())
    }

    pub(super) fn replace_name(&mut self, name: block::Named<'_>) -> Result<(), insert::Error> {
        let (first, second) = name.span().parts();
        self.active.set_prefix([first, second])?;
        self.active.header_mut().proof = name.proof();
        Ok(())
    }
}

impl<T: ledger::Access<Format = Staged>> Draft<T, block::Value> {
    pub(super) fn flags(&self) -> u8 {
        let state = self.active.table().header();
        Whole::from_value(state.proof, state.value).compact()
    }
}
