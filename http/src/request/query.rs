use std::{borrow::Borrow, ops};

use o3::buffer::{
    self,
    pool::{self, owners},
};

use crate::{
    field::scan::Match,
    h1::head::line,
    request::{RangeError, span},
};

/// A query range admitted once against its immutable request storage.
pub struct Entries<'a, const WIRE: bool = false> {
    rest: &'a [u8],
    origin: usize,
}

impl<'a> Entries<'a> {
    pub fn try_new(raw: &'a [u8], range: ops::Range<usize>) -> Result<Self, RangeError> {
        Ok(Self::from_source(raw, RangeError::get(raw, range)?))
    }
}

impl<'a, const WIRE: bool> Entries<'a, WIRE> {
    fn from_source(source: &[u8], rest: &'a [u8]) -> Self {
        Self {
            rest,
            origin: source.as_ptr().addr(),
        }
    }
}

impl<'a> Entries<'a, true> {
    pub(crate) fn decoded(bytes: &'a [u8], offset: usize) -> Self {
        Self { rest: bytes, origin: bytes.as_ptr().addr().wrapping_sub(offset) }
    }

    pub(crate) fn line<S: buffer::raw::Source, P: Borrow<line::Parts>>(
        request: &'a line::Request<S, P>,
    ) -> Option<Self> {
        let span = request.plan().query_span()?;
        let source = request.source();
        // SAFETY: the line or its snapshot preserves the same bytes and compact offsets.
        let rest = unsafe { source.get_unchecked(span.start()..span.end()) };
        Some(Self::from_source(source, rest))
    }

    pub(crate) fn target<S>(
        source: &'a pool::Span<owners::Plain<pool::Layout>, pool::Owned, S>,
        range: ops::Range<usize>,
    ) -> Option<Self> {
        let source = source.as_slice();
        Some(Self::from_source(source, source.get(range)?))
    }

    pub const fn as_bytes(&self) -> &'a [u8] {
        self.rest
    }

    pub fn range(&self) -> ops::Range<usize> {
        let start = self.rest.as_ptr().addr().wrapping_sub(self.origin);
        start..start + self.rest.len()
    }

    /// The suffix following the byte at the given target offset.
    pub fn after(&self, offset: usize) -> Option<Self> {
        let (_, rest) = self.rest.get(offset..)?.split_first()?;
        Some(Self { rest, ..*self })
    }
}

/// A borrowed part of the query at its original request offset.
pub struct Entry<'a, const WIRE: bool = false> {
    bytes: &'a [u8],
    origin: usize,
}

impl<'a, const WIRE: bool> Entry<'a, WIRE> {
    pub const fn as_bytes(&self) -> &'a [u8] {
        self.bytes
    }

    pub fn start(&self) -> usize {
        self.bytes.as_ptr().addr().wrapping_sub(self.origin)
    }

    pub fn range(&self) -> ops::Range<usize> {
        let start = self.start();
        start..start + self.bytes.len()
    }

    pub fn split(self) -> (Self, Self) {
        let (name, value) = split(self.bytes, b'=');
        (
            Self {
                bytes: name,
                ..self
            },
            Self {
                bytes: value,
                ..self
            },
        )
    }

    pub fn skip(self, len: usize) -> Self {
        let (_, bytes) = self.bytes.split_at(len.min(self.bytes.len()));
        Self { bytes, ..self }
    }

    pub fn try_span(&self) -> Result<span::Span, span::Error> {
        let start = self.start();
        if WIRE && start < u32::MAX as usize {
            return Ok(span::Span::pack(start, self.bytes.len()));
        }
        span::Span::checked(start, self.bytes.len())
    }
}

fn split(bytes: &[u8], sep: u8) -> (&[u8], &[u8]) {
    Match::find(sep, bytes).map_or_else(
        || bytes.split_at(bytes.len()),
        |found| (found.prefix(), found.suffix()),
    )
}

impl<'a, const WIRE: bool> Iterator for Entries<'a, WIRE> {
    type Item = Entry<'a, WIRE>;

    fn next(&mut self) -> Option<Self::Item> {
        while !self.rest.is_empty() {
            let (bytes, rest) = split(self.rest, b'&');
            self.rest = rest;
            if !bytes.is_empty() {
                return Some(Entry {
                    bytes,
                    origin: self.origin,
                });
            }
        }
        None
    }
}
