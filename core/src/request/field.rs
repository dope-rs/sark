//! Parsed request field contracts.

use std::{mem, ops};

use sark_http::{
    field::{
        head,
        text::{Ascii, IntError},
    },
    request::{RangeError, query::Entry, span},
};

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Path(RangeError),
    Span(span::Error),
    Integer {
        start: usize,
        end: usize,
        cause: IntError,
    },
    Boolean {
        start: usize,
        end: usize,
    },
    AcceptEncoding(head::Error),
}

impl Error {
    fn integer<T>(parsed: Result<T, IntError>, range: ops::Range<usize>) -> Result<T, Self> {
        match parsed {
            Ok(value) => Ok(value),
            Err(cause) => Err(Self::Integer {
                start: range.start,
                end: range.end,
                cause,
            }),
        }
    }
}

pub trait Value: Sized {
    /// Parsing and dropping the result have no external effects and require no retained wire bytes.
    const EARLY_QUERY: bool = false;

    /// Parses the bytes, reporting failures at the supplied source range.
    fn parse(value: &[u8], range: ops::Range<usize>) -> Result<Self, Error>;

    fn parse_query<const WIRE: bool>(entry: &Entry<'_, WIRE>) -> Result<Self, Error> {
        let bytes = entry.as_bytes();
        if !WIRE || bytes.is_empty() {
            entry.try_span().map_err(Error::Span)?;
        }
        Self::parse(bytes, entry.range())
    }

    fn try_parse(path: &[u8], range: ops::Range<usize>) -> Result<Self, Error> {
        let value = RangeError::get(path, range.clone()).map_err(Error::Path)?;
        Self::parse(value, range)
    }
}

impl Value for u8 {
    const EARLY_QUERY: bool = true;

    fn parse(value: &[u8], range: ops::Range<usize>) -> Result<Self, Error> {
        Error::integer(Ascii::new(value).parse_u8(), range)
    }
}

impl Value for u16 {
    const EARLY_QUERY: bool = true;

    fn parse(value: &[u8], range: ops::Range<usize>) -> Result<Self, Error> {
        Error::integer(Ascii::new(value).parse_u16(), range)
    }
}

impl Value for usize {
    const EARLY_QUERY: bool = true;

    fn parse(value: &[u8], range: ops::Range<usize>) -> Result<Self, Error> {
        Error::integer(Ascii::new(value).parse_usize(), range)
    }
}

impl Value for u64 {
    const EARLY_QUERY: bool = true;

    fn parse(value: &[u8], range: ops::Range<usize>) -> Result<Self, Error> {
        Error::integer(Ascii::new(value).parse_u64(), range)
    }
}

impl Value for bool {
    const EARLY_QUERY: bool = true;

    fn parse(value: &[u8], range: ops::Range<usize>) -> Result<Self, Error> {
        if value.eq_ignore_ascii_case(b"true") || value == b"1" {
            return Ok(true);
        }
        if value.eq_ignore_ascii_case(b"false") || value == b"0" {
            return Ok(false);
        }
        Err(Error::Boolean {
            start: range.start,
            end: range.end,
        })
    }
}

const _: () = {
    assert!(mem::size_of::<RangeError>() == mem::size_of::<usize>() * 4);
    assert!(!mem::needs_drop::<RangeError>());
    assert!(mem::size_of::<Error>() == mem::size_of::<usize>() * 5);
    assert!(mem::size_of::<Option<Error>>() == mem::size_of::<Error>());
    assert!(mem::size_of::<Result<(), Error>>() == mem::size_of::<Error>());
    assert!(!mem::needs_drop::<Error>());
};
