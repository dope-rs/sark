use std::ops;

use o3::buffer::pool::{self, owners};

use crate::{
    field::{
        scan::{self, Match},
        text::IntError,
    },
    request::{RangeError, span},
    uri::path,
};

mod field;
pub use field::Field;

pub trait Name<const SLOT: u16> {
    const BYTES: &'static [u8];
}

const fn is_allowed<P: Syntax>(mut name: &[u8]) -> bool {
    while let [byte, tail @ ..] = name {
        if matches!(*byte, b'=' | b'&') || P::LINE && *byte == b' ' {
            return false;
        }
        name = tail;
    }
    true
}

/// A query range admitted once against its immutable request storage.
pub struct Entries<'a, const WIRE: bool = false, P = ()> {
    rest: &'a [u8],
    origin: usize,
    policy: P,
}

pub trait Syntax {
    const LINE: bool;
    /// The syntax accepts query names admitted by `Uri::is_uri_name`.
    const MATCHED_NAME: bool = false;

    fn split<'a>(&mut self, bytes: &'a [u8], start: usize) -> (&'a [u8], &'a [u8]);
    fn is_name(&mut self, bytes: &[u8], len: usize, start: usize) -> bool;
}

impl Syntax for () {
    const LINE: bool = false;
    const MATCHED_NAME: bool = true;

    fn split<'a>(&mut self, bytes: &'a [u8], _: usize) -> (&'a [u8], &'a [u8]) {
        split(bytes, b'&')
    }

    fn is_name(&mut self, _: &[u8], _: usize, _: usize) -> bool {
        true
    }
}

pub struct Uri<const LINE: bool> {
    error: Option<path::Error>,
}

impl<const LINE: bool> Uri<LINE> {
    pub const fn is_uri_name(mut name: &[u8]) -> bool {
        loop {
            match name {
                [] => return true,
                [byte, tail @ ..] if scan::is_query_byte(*byte) => name = tail,
                [b'%', a, b, tail @ ..] if a.is_ascii_hexdigit() && b.is_ascii_hexdigit() => {
                    name = tail;
                }
                _ => return false,
            }
        }
    }

    pub(crate) fn entries(bytes: &[u8], start: usize) -> Entries<'_, false, Self> {
        Entries {
            rest: bytes,
            origin: bytes.as_ptr().addr().wrapping_sub(start),
            policy: Self { error: None },
        }
    }
}

impl<const LINE: bool> Syntax for Uri<LINE> {
    const LINE: bool = LINE;
    const MATCHED_NAME: bool = true;

    fn split<'a>(&mut self, bytes: &'a [u8], start: usize) -> (&'a [u8], &'a [u8]) {
        match path::field::<LINE>(bytes, start) {
            Ok(parts) => parts,
            Err(error) => {
                self.error = Some(error);
                (&bytes[..0], &bytes[bytes.len()..])
            }
        }
    }

    fn is_name(&mut self, bytes: &[u8], len: usize, start: usize) -> bool {
        let at = match path::query_end::<false, false>(&bytes[..len], start) {
            Ok(_) => return true,
            Err(path::Error::Byte { at, .. } | path::Error::Escape { at, .. }) => at,
        };
        match path::query_end::<LINE, false>(&bytes[at - start..], at) {
            Ok(rest) => bytes.len() - rest.len() >= len,
            Err(error) => {
                self.error = Some(error);
                false
            }
        }
    }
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
            policy: (),
        }
    }
}

impl<'a, const LINE: bool> Entries<'a, false, Uri<LINE>> {
    /// The bytes after the admitted query.
    pub(crate) fn finish(self) -> Result<&'a [u8], path::Error> {
        match (self.policy.error, self.rest) {
            (Some(error), _) => Err(error),
            (None, []) => Ok(self.rest),
            (None, [b' ', ..]) if LINE => Ok(self.rest),
            (None, rest) => path::query_end::<LINE, false>(rest, offset(self.origin, rest)),
        }
    }
}

impl<'a, const WIRE: bool, P: Syntax> Entries<'a, WIRE, P> {
    pub fn remaining(&mut self) -> Option<&'a [u8]> {
        while let [b'&', rest @ ..] = self.rest {
            self.rest = rest;
        }
        if P::LINE && matches!(self.rest, [b'%'] | [b'%', _]) {
            self.rest = &[];
        }
        (!self.rest.is_empty() && !(P::LINE && self.rest[0] == b' ')).then_some(self.rest)
    }

    pub fn matched<N: Name<SLOT>, const SLOT: u16>(
        &mut self,
    ) -> Option<Field<'_, 'a, WIRE, P, true>> {
        if const { !is_allowed::<P>(N::BYTES) } {
            return None;
        }
        let suffix = self.rest.strip_prefix(N::BYTES)?;
        let value = match suffix {
            [b'=', value @ ..] => value,
            [b'&', ..] => suffix,
            [b' ', ..] if P::LINE => suffix,
            [] if !P::LINE => suffix,
            _ => return None,
        };
        let value = if const { P::MATCHED_NAME && Uri::<false>::is_uri_name(N::BYTES) } {
            value
        } else {
            self.checked(N::BYTES.len(), value)
        };
        Some(Field::new(value, self))
    }

    fn checked(&mut self, name: usize, value: &'a [u8]) -> &'a [u8] {
        let bytes = self.rest;
        if self.policy.is_name(bytes, name, offset(self.origin, bytes)) {
            value
        } else {
            &bytes[bytes.len()..]
        }
    }

    pub fn field(&mut self, name: usize) -> Field<'_, 'a, WIRE, P> {
        let suffix = self.rest.split_at(name.min(self.rest.len())).1;
        Field::new(suffix, self)
    }

    fn whole(&mut self) -> Entry<'a, WIRE> {
        Field::<WIRE, P, true>::new(self.rest, self).read()
    }

    pub fn take_name(&mut self) -> Entry<'a, WIRE> {
        self.whole().split().0
    }
}

impl<'a> Entries<'a, true> {
    pub(crate) fn decoded(bytes: &'a [u8], offset: usize) -> Self {
        Self {
            rest: bytes,
            origin: bytes.as_ptr().addr().wrapping_sub(offset),
            policy: (),
        }
    }

    pub fn target<S>(
        source: &'a pool::Span<owners::Plain<pool::Layout>, pool::Owned, S>,
        range: ops::Range<usize>,
    ) -> Option<Self> {
        let source = source.as_slice();
        Some(Self::from_source(source, source.get(range)?))
    }

    pub const fn as_bytes(&self) -> &'a [u8] {
        self.rest
    }

    pub fn split_at(&self, end: usize) -> Option<(&'a [u8], Option<Self>)> {
        let (path, tail) = self.rest.split_at_checked(end)?;
        let query = match tail {
            [] => None,
            [_, rest @ ..] => Some(Self { rest, ..*self }),
        };
        Some((path, query))
    }

    /// The suffix following the byte at the given target offset.
    pub fn after(&self, offset: usize) -> Option<Self> {
        self.split_at(offset)?.1
    }
}

/// A borrowed part of the query at its original request offset.
#[derive(Debug)]
pub struct Entry<'a, const WIRE: bool = false> {
    bytes: &'a [u8],
    origin: usize,
}

/// A field failed span admission or integer decoding.
#[derive(Debug)]
pub enum NumberError<'a, const WIRE: bool> {
    Span(span::Error),
    Integer(Entry<'a, WIRE>, IntError),
    Positive,
}

impl<'a, const WIRE: bool> Entry<'a, WIRE> {
    pub const fn as_bytes(&self) -> &'a [u8] {
        self.bytes
    }

    pub fn start(&self) -> usize {
        offset(self.origin, self.bytes)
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
        Self::span(self.start(), self.bytes.len())
    }

    fn span(start: usize, len: usize) -> Result<span::Span, span::Error> {
        if WIRE && start < u32::MAX as usize {
            return Ok(span::Span::pack(start, len as u32));
        }
        span::Span::checked(start, len)
    }
}

fn offset(origin: usize, bytes: &[u8]) -> usize {
    bytes.as_ptr().addr().wrapping_sub(origin)
}

fn split(bytes: &[u8], sep: u8) -> (&[u8], &[u8]) {
    Match::find(sep, bytes).map_or_else(
        || bytes.split_at(bytes.len()),
        |found| (found.prefix(), found.suffix()),
    )
}

impl<'a, const WIRE: bool, P: Syntax> Iterator for Entries<'a, WIRE, P> {
    type Item = Entry<'a, WIRE>;

    fn next(&mut self) -> Option<Self::Item> {
        self.remaining()?;
        Some(self.whole())
    }
}
