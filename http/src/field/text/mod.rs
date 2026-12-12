//! ASCII field and request-value parsing helpers.

pub mod percent;

use crate::request::query::Syntax;
use percent::octet;

pub(crate) const fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

pub struct Ascii<'a> {
    bytes: &'a [u8],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntError {
    Empty,
    InvalidByte,
    Overflow,
}

impl<'a> Ascii<'a> {
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    pub fn hex_octet(&self) -> Option<u8> {
        let &[high, low] = self.bytes else {
            return None;
        };
        octet::decode(high, low)
    }

    pub fn parse_u8(&self) -> Result<u8, IntError> {
        Ok(parse::<{ u8::MAX as u64 }, false, false, false, ()>(self.bytes, 0).0? as u8)
    }

    pub fn parse_u16(&self) -> Result<u16, IntError> {
        Ok(parse::<{ u16::MAX as u64 }, false, false, false, ()>(self.bytes, 0).0? as u16)
    }

    pub fn parse_usize(&self) -> Result<usize, IntError> {
        Ok(parse::<{ usize::MAX as u64 }, false, false, false, ()>(self.bytes, 0).0? as usize)
    }

    pub fn prefix(&self) -> Result<(usize, &'a [u8]), IntError> {
        let (value, tail, _) =
            parse::<{ usize::MAX as u64 }, false, true, false, ()>(self.bytes, 0);
        Ok((value? as usize, tail))
    }

    pub fn parse_u64(&self) -> Result<u64, IntError> {
        parse::<{ u64::MAX }, false, false, false, ()>(self.bytes, 0).0
    }

    /// Continues an unsigned decimal across fragments, starting with `Err(IntError::Empty)`.
    pub fn extend_u64(&self, previous: Result<u64, IntError>) -> Result<u64, IntError> {
        if self.bytes.is_empty() {
            return previous;
        }
        let value = match previous {
            Ok(value) => value,
            Err(IntError::Empty) => 0,
            Err(error) => return Err(error),
        };
        parse::<{ u64::MAX }, false, false, false, ()>(self.bytes, value).0
    }
}

pub(crate) fn query<const MAX: u64, const SIGNED: bool, P: Syntax>(
    bytes: &[u8],
) -> (Result<u64, IntError>, &[u8], usize) {
    parse::<MAX, SIGNED, false, true, P>(bytes, 0)
}

fn parse<const MAX: u64, const SIGNED: bool, const PREFIX: bool, const QUERY: bool, P: Syntax>(
    bytes: &[u8],
    mut value: u64,
) -> (Result<u64, IntError>, &[u8], usize) {
    let maximum = const { MAX + SIGNED as u64 };
    let checked = value != 0 || bytes.len() > maximum.checked_ilog10().unwrap_or(0) as usize;
    let mut rest = bytes;
    let next = loop {
        let Some((&byte, tail)) = rest.split_first() else {
            break rest;
        };
        if !byte.is_ascii_digit() {
            if QUERY && byte == b'&' {
                break tail;
            }
            if QUERY && P::LINE && byte == b' ' || PREFIX && rest.len() != bytes.len() {
                break rest;
            }
            return (Err(IntError::InvalidByte), rest, bytes.len() - rest.len());
        }
        let digit = u64::from(byte - b'0');
        if checked && (value > maximum / 10 || value == maximum / 10 && digit > maximum % 10) {
            return (Err(IntError::Overflow), rest, bytes.len() - rest.len());
        }
        value = value * 10 + digit;
        rest = tail;
    };
    let len = bytes.len() - rest.len();
    let value = if len == 0 {
        Err(IntError::Empty)
    } else {
        Ok(value)
    };
    (value, next, len)
}
