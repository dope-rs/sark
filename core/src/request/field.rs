//! Parsed request field contracts.

use std::{mem, ops};

use o3::{
    alloc,
    buffer::{storage, write::consume},
};
use sark_http::{
    field::{
        head,
        text::{Ascii, IntError},
    },
    request::{query::Entry, span},
};

use crate::request::path;

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Capacity(consume::Error),
    Exhausted(alloc::Exhausted),
    Path(path::Error),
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

impl From<storage::AllocError> for Error {
    fn from(error: storage::AllocError) -> Self {
        match error {
            storage::AllocError::Capacity(error) => Self::Capacity(error),
            storage::AllocError::Exhausted(error) => Self::Exhausted(error),
        }
    }
}

pub trait Value: Sized {
    fn parse_value(value: &[u8], span: span::Span) -> Result<Self, Error>;
}

pub trait Path: Sized {
    /// Parsing and dropping the result have no external effects and require no retained wire bytes.
    const EARLY_QUERY: bool = false;

    fn parse_query<const WIRE: bool>(entry: &Entry<'_, WIRE>) -> Result<Self, Error> {
        let bytes = entry.as_bytes();
        if !WIRE || bytes.is_empty() {
            entry.try_span().map_err(Error::Span)?;
        }
        Self::parse(path::Capture::new(bytes, entry.start()))
    }

    fn try_parse(path: &path::Target<'_>, range: ops::Range<usize>) -> Result<Self, Error> {
        Self::parse(path.try_capture(range).map_err(Error::Path)?)
    }

    fn parse(capture: path::Capture<'_>) -> Result<Self, Error>;
}

impl Value for storage::Shared {
    fn parse_value(value: &[u8], _: span::Span) -> Result<Self, Error> {
        storage::Shared::try_copy(value).map_err(Error::from)
    }
}

impl Value for u8 {
    fn parse_value(value: &[u8], span: span::Span) -> Result<Self, Error> {
        integer(Ascii::new(value).parse_u8(), span.start()..span.end())
    }
}

impl Path for u8 {
    const EARLY_QUERY: bool = true;

    fn parse(capture: path::Capture<'_>) -> Result<Self, Error> {
        integer(Ascii::new(capture.as_bytes()).parse_u8(), capture.range())
    }
}

impl Value for u16 {
    fn parse_value(value: &[u8], span: span::Span) -> Result<Self, Error> {
        integer(Ascii::new(value).parse_u16(), span.start()..span.end())
    }
}

impl Path for u16 {
    const EARLY_QUERY: bool = true;

    fn parse(capture: path::Capture<'_>) -> Result<Self, Error> {
        integer(Ascii::new(capture.as_bytes()).parse_u16(), capture.range())
    }
}

impl Value for usize {
    fn parse_value(value: &[u8], span: span::Span) -> Result<Self, Error> {
        integer(
            Ascii::new(value).parse_usize(),
            span.start()..span.end(),
        )
    }
}

impl Path for usize {
    const EARLY_QUERY: bool = true;

    fn parse(capture: path::Capture<'_>) -> Result<Self, Error> {
        integer(
            Ascii::new(capture.as_bytes()).parse_usize(),
            capture.range(),
        )
    }
}

impl Value for u64 {
    fn parse_value(value: &[u8], span: span::Span) -> Result<Self, Error> {
        integer(
            Ascii::new(value).parse_u64(),
            span.start()..span.end(),
        )
    }
}

impl Path for u64 {
    const EARLY_QUERY: bool = true;

    fn parse(capture: path::Capture<'_>) -> Result<Self, Error> {
        integer(Ascii::new(capture.as_bytes()).parse_u64(), capture.range())
    }
}

impl Value for bool {
    fn parse_value(value: &[u8], span: span::Span) -> Result<Self, Error> {
        boolean(value, span.start()..span.end())
    }
}

impl Path for bool {
    const EARLY_QUERY: bool = true;

    fn parse(capture: path::Capture<'_>) -> Result<Self, Error> {
        boolean(capture.as_bytes(), capture.range())
    }
}

fn integer<T>(value: Result<T, IntError>, range: ops::Range<usize>) -> Result<T, Error> {
    value.map_err(|cause| Error::Integer {
        start: range.start,
        end: range.end,
        cause,
    })
}

fn boolean(value: &[u8], range: ops::Range<usize>) -> Result<bool, Error> {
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

const _: () = {
    assert!(mem::size_of::<Error>() == mem::size_of::<usize>() * 5);
    assert!(mem::size_of::<Option<Error>>() == mem::size_of::<Error>());
    assert!(mem::size_of::<Result<(), Error>>() == mem::size_of::<Error>());
    assert!(!mem::needs_drop::<Error>());
};
