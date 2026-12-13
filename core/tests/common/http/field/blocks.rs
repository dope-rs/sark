use o3::buffer::{pool, write::consume};
use sark_core::http::field::metadata::{map, map::record::Entry, packed, section::storage};

#[derive(Debug)]
pub enum Error {
    Fields(map::Error),
    Pool(pool::CreateError),
    Write(consume::Error),
    Format(storage::Fault),
}

fn lease(bytes: &[u8]) -> Result<pool::Span, Error> {
    let mut span = pool::Span::try_new(bytes.len().max(1)).map_err(Error::Pool)?;
    span.try_append(bytes).map_err(Error::Write)?.commit();
    Ok(span)
}

pub trait Invalid: Sized {
    fn try_invalid<const LEN: usize>() -> Result<Self, Error>;
}

impl Invalid for pool::Span {
    fn try_invalid<const LEN: usize>() -> Result<Self, Error> {
        let mut prefix = [0; LEN];
        prefix[LEN - 1] = 2;
        lease(&prefix)
    }
}

pub trait Decode: Sized {
    fn try_decode<'a>(entries: impl IntoIterator<Item = Entry<'a>>) -> Result<Self, Error>;
}

impl Decode for packed::Decoded {
    fn try_decode<'a>(entries: impl IntoIterator<Item = Entry<'a>>) -> Result<Self, Error> {
        let mut fields = map::Fields::new();
        for entry in entries {
            fields.push_entry(entry).map_err(Error::Fields)?;
        }
        Self::try_from(lease(fields.as_bytes())?).map_err(Error::Format)
    }
}
