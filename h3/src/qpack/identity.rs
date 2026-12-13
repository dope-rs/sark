use o3::{alloc, buffer::write::Sink};
use sark_core::http::field::metadata::map::record;

/// Ordered decompressed field names and values, independent of QPACK encoding.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Identity(Vec<u8>);

impl Identity {
    pub(crate) const fn new() -> Self {
        Self(Vec::new())
    }

    pub(crate) fn try_field(
        &mut self,
        name: record::Span<'_>,
        value: record::Span<'_>,
    ) -> Result<(), alloc::Error> {
        let (name_a, name_b) = name.parts();
        let (value_a, value_b) = value.parts();
        self.0.write_slices([
            &(name.len() as u64).to_le_bytes(),
            name_a,
            name_b,
            &(value.len() as u64).to_le_bytes(),
            value_a,
            value_b,
        ])
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn capacity(&self) -> usize {
        self.0.capacity()
    }
}

const _: () = assert!(usize::BITS <= u64::BITS);
