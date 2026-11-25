use crate::{
    field::{head, scan::Match},
    h1::field::{cursor::Line, syntax::Error},
    request::span,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Entry<'owner> {
    name: &'owner [u8],
    value: &'owner [u8],
    name_span: span::Span,
    value_span: span::Span,
    line_span: span::Span,
}

impl<'owner> Entry<'owner> {
    /// Splits one CRLF-terminated field without validating its name or value.
    /// Admitted sections retain their grammar proof; arbitrary input returns `None`
    /// when a required delimiter is missing. The value retains its original OWS.
    pub fn split(bytes: &[u8]) -> Option<(&[u8], &[u8], &[u8])> {
        let end = Match::find(b'\r', bytes)?;
        let rest = end.suffix().strip_prefix(b"\n")?;
        let colon = Match::find(b':', end.prefix())?;
        Some((colon.prefix(), colon.suffix(), rest))
    }

    pub(crate) fn kind(&self) -> head::Name {
        match head::Name::from_h1(self.name()) {
            Some(name) => name,
            None => head::Name::Regular,
        }
    }

    pub fn name(&self) -> &'owner [u8] {
        self.name
    }

    pub fn value(&self) -> &'owner [u8] {
        self.value
    }

    pub const fn name_span(&self) -> span::Span {
        self.name_span
    }

    pub const fn value_span(&self) -> span::Span {
        self.value_span
    }

    pub const fn line_span(&self) -> span::Span {
        self.line_span
    }
}

impl Line {
    pub fn bind(self, bytes: &[u8]) -> Result<Entry<'_>, Error> {
        let start = self.start as usize;
        let raw = (self.raw - self.start) as usize;
        let end = (self.end - self.start) as usize;
        let name = bytes.get(..raw - 1).ok_or(Error::Invalid)?;
        let untrimmed = bytes.get(raw..end).ok_or(Error::Invalid)?;
        let trimmed = untrimmed.trim_ascii_start();
        let value_start = self.end as usize - trimmed.len();
        let value = crate::field::Error::trim_ows(trimmed);
        Ok(Entry {
            name,
            value,
            name_span: span::Span::from_range(start..self.raw as usize - 1)
                .map_err(|_| Error::Invalid)?,
            value_span: span::Span::checked(value_start, value.len())
                .map_err(|_| Error::Invalid)?,
            line_span: span::Span::from_range(start..self.end as usize + 2)
                .map_err(|_| Error::Invalid)?,
        })
    }
}

const _: () = assert!(core::mem::size_of::<Entry<'_>>() == 56);
