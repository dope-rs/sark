//! Parsed request field contracts.

use std::{
    mem,
    num::{IntErrorKind, ParseIntError},
    ops,
    str::{self, FromStr, Utf8Error},
};

use sark_http::{
    field::{
        head,
        text::{Ascii, IntError},
    },
    request::{
        RangeError,
        query::{self, Syntax},
        span,
    },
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
    fn integer(cause: IntError, range: ops::Range<usize>) -> Self {
        Self::Integer {
            start: range.start,
            end: range.end,
            cause,
        }
    }
}

pub trait Value: Sized {
    /// Parsing and dropping the result have no external effects and require no retained wire bytes.
    const EARLY_QUERY: bool = false;

    /// Parses the bytes, reporting failures at the supplied source range.
    fn parse(value: &[u8], range: ops::Range<usize>) -> Result<Self, Error>;

    fn take_query<const CHECK: bool, const WIRE: bool, P: Syntax, const MATCHED: bool>(
        field: query::raw::Field<'_, '_, WIRE, P, MATCHED>,
    ) -> Result<Self, Error> {
        let entry = field.read();
        let bytes = entry.as_bytes();
        if CHECK || !WIRE || bytes.is_empty() {
            entry.try_span().map_err(Error::Span)?;
        }
        Self::parse(bytes, entry.range())
    }

    fn try_parse(path: &[u8], range: ops::Range<usize>) -> Result<Self, Error> {
        let value = RangeError::get(path, range.clone()).map_err(Error::Path)?;
        Self::parse(value, range)
    }
}

fn integer<const MAX: u64, const CHECK: bool, const WIRE: bool, P: Syntax, const MATCHED: bool>(
    field: query::raw::Field<'_, '_, WIRE, P, MATCHED>,
) -> Result<u64, Error> {
    let start = field.start();
    field
        .take_integer::<MAX, false, CHECK>()
        .map_err(|error| match error {
            query::NumberError::Span(cause) => Error::Span(cause),
            query::NumberError::Integer(entry, cause) => Error::integer(cause, entry.range()),
            query::NumberError::Positive => Error::integer(IntError::Overflow, start..start),
        })
}

impl Value for u8 {
    const EARLY_QUERY: bool = true;

    fn parse(value: &[u8], range: ops::Range<usize>) -> Result<Self, Error> {
        Ascii::new(value)
            .parse_u8()
            .map_err(|cause| Error::integer(cause, range))
    }

    fn take_query<const CHECK: bool, const WIRE: bool, P: Syntax, const MATCHED: bool>(
        field: query::raw::Field<'_, '_, WIRE, P, MATCHED>,
    ) -> Result<Self, Error> {
        integer::<{ u8::MAX as u64 }, CHECK, WIRE, P, MATCHED>(field).map(|value| value as u8)
    }
}

impl Value for u16 {
    const EARLY_QUERY: bool = true;

    fn parse(value: &[u8], range: ops::Range<usize>) -> Result<Self, Error> {
        Ascii::new(value)
            .parse_u16()
            .map_err(|cause| Error::integer(cause, range))
    }

    fn take_query<const CHECK: bool, const WIRE: bool, P: Syntax, const MATCHED: bool>(
        field: query::raw::Field<'_, '_, WIRE, P, MATCHED>,
    ) -> Result<Self, Error> {
        integer::<{ u16::MAX as u64 }, CHECK, WIRE, P, MATCHED>(field).map(|value| value as u16)
    }
}

impl Value for usize {
    const EARLY_QUERY: bool = true;

    fn parse(value: &[u8], range: ops::Range<usize>) -> Result<Self, Error> {
        Ascii::new(value)
            .parse_usize()
            .map_err(|cause| Error::integer(cause, range))
    }

    fn take_query<const CHECK: bool, const WIRE: bool, P: Syntax, const MATCHED: bool>(
        field: query::raw::Field<'_, '_, WIRE, P, MATCHED>,
    ) -> Result<Self, Error> {
        integer::<{ usize::MAX as u64 }, CHECK, WIRE, P, MATCHED>(field).map(|value| value as usize)
    }
}

impl Value for u64 {
    const EARLY_QUERY: bool = true;

    fn parse(value: &[u8], range: ops::Range<usize>) -> Result<Self, Error> {
        Ascii::new(value)
            .parse_u64()
            .map_err(|cause| Error::integer(cause, range))
    }

    fn take_query<const CHECK: bool, const WIRE: bool, P: Syntax, const MATCHED: bool>(
        field: query::raw::Field<'_, '_, WIRE, P, MATCHED>,
    ) -> Result<Self, Error> {
        integer::<{ u64::MAX }, CHECK, WIRE, P, MATCHED>(field)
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

/// Signed integer failure retained in a typed request field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumberError {
    Utf8(Utf8Error),
    Parse(IntErrorKind),
}

trait Signed: FromStr<Err = ParseIntError> {
    const WIDE: bool;

    fn from_integer(value: u64) -> Self;
}

impl Signed for i32 {
    const WIDE: bool = false;

    fn from_integer(value: u64) -> Self {
        value as Self
    }
}

impl Signed for i64 {
    const WIDE: bool = true;

    fn from_integer(value: u64) -> Self {
        value as Self
    }
}

impl<T: Signed> Value for Result<T, NumberError> {
    const EARLY_QUERY: bool = true;

    fn parse(bytes: &[u8], _: ops::Range<usize>) -> Result<Self, Error> {
        Ok(parse_number(bytes, None))
    }

    fn take_query<const CHECK: bool, const WIRE: bool, P: Syntax, const MATCHED: bool>(
        field: query::raw::Field<'_, '_, WIRE, P, MATCHED>,
    ) -> Result<Self, Error> {
        let scanned = if const { T::WIDE } {
            field.take_integer::<{ i64::MAX as u64 }, true, CHECK>()
        } else {
            field.take_integer::<{ i32::MAX as u64 }, true, CHECK>()
        };
        match scanned {
            Ok(value) => Ok(Ok(T::from_integer(value))),
            Err(query::NumberError::Span(cause)) => Err(Error::Span(cause)),
            Err(query::NumberError::Integer(entry, cause)) => {
                Ok(parse_number(entry.as_bytes(), Some(cause)))
            }
            Err(query::NumberError::Positive) => {
                Ok(Err(NumberError::Parse(IntErrorKind::PosOverflow)))
            }
        }
    }
}

#[cold]
fn parse_number<T: FromStr<Err = ParseIntError>>(
    bytes: &[u8],
    cause: Option<IntError>,
) -> Result<T, NumberError> {
    let value = str::from_utf8(bytes).map_err(NumberError::Utf8)?;
    if cause == Some(IntError::Overflow) {
        return Err(NumberError::Parse(if bytes.starts_with(b"-") {
            IntErrorKind::NegOverflow
        } else {
            IntErrorKind::PosOverflow
        }));
    }
    value
        .parse()
        .map_err(|cause: ParseIntError| NumberError::Parse(*cause.kind()))
}

const _: () = {
    assert!(mem::size_of::<RangeError>() == mem::size_of::<usize>() * 4);
    assert!(!mem::needs_drop::<RangeError>());
    assert!(mem::size_of::<Error>() == mem::size_of::<usize>() * 5);
    assert!(mem::size_of::<Option<Error>>() == mem::size_of::<Error>());
    assert!(mem::size_of::<Result<(), Error>>() == mem::size_of::<Error>());
    assert!(!mem::needs_drop::<Error>());
};
