use sark_core::http::field::metadata::map::record::Entry;
use sark_h2::hpack::encode::{self, Encoder};

pub const WIDE_INDEXED: Entry<'static> = Entry::new(b"x-name", b"0");

pub trait Prime {
    /// Retains 66 distinct fields so the oldest one has HPACK index 127.
    fn try_wide(&mut self) -> Result<(Vec<u8>, Vec<u8>), encode::Error>;
}

impl Prime for Encoder {
    fn try_wide(&mut self) -> Result<(Vec<u8>, Vec<u8>), encode::Error> {
        let mut values = Vec::new();
        for index in 0..66 {
            values.push(index.to_string());
        }
        let mut fields = super::GET.to_vec();
        for value in &values {
            fields.push(Entry::new(WIDE_INDEXED.name, value.as_bytes()));
        }
        let warm = super::Fields::new(&fields).try_with(self)?;
        let mut fields = super::GET.to_vec();
        fields.push(WIDE_INDEXED);
        Ok((warm, super::Fields::new(&fields).try_with(self)?))
    }
}
