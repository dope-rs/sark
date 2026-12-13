use o3::{buffer::write::Sink, depot::map::ledger};

use crate::http::{
    field::metadata::block,
    payload::compress::dynamic::{insert::write::Phase, mode::Staged},
};

pub struct Writer<'a, S> {
    inner: ledger::Writer<'a, Staged>,
    mark: S,
}

impl<'a, S: Phase> Writer<'a, S> {
    pub(super) fn new(mut inner: ledger::Writer<'a, Staged>) -> Self {
        let mark = *inner.header_mut().scan::<S>();
        Self { inner, mark }
    }

    pub fn rollback(self) {
        *self.inner.rollback().scan::<S>() = self.mark;
    }
}

impl<S: Phase> Sink for Writer<'_, S> {
    type Error = ledger::WriteError;

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Self::Error> {
        self.inner.try_write([bytes])?;
        self.inner.header_mut().scan::<S>().extend(bytes);
        Ok(())
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Self::Error> {
        self.inner.try_write(slices)?;
        let scan = self.inner.header_mut().scan::<S>();
        for bytes in slices {
            scan.extend(bytes);
        }
        Ok(())
    }
}

const _: () = {
    let limit = 3 * size_of::<usize>() + 4 * size_of::<u32>();
    assert!(size_of::<Writer<'_, block::Scan>>() <= limit);
    assert!(size_of::<Writer<'_, block::Value>>() <= limit);
};
