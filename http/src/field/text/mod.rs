//! ASCII field and request-value parsing helpers.

pub mod percent;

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
        Ok(parse::<{ u8::MAX as u64 }, false>(self.bytes, 0)?.0 as u8)
    }

    pub fn parse_u16(&self) -> Result<u16, IntError> {
        Ok(parse::<{ u16::MAX as u64 }, false>(self.bytes, 0)?.0 as u16)
    }

    pub fn parse_usize(&self) -> Result<usize, IntError> {
        Ok(parse::<{ usize::MAX as u64 }, false>(self.bytes, 0)?.0 as usize)
    }

    pub fn prefix(&self) -> Result<(usize, &'a [u8]), IntError> {
        let (value, tail) = parse::<{ usize::MAX as u64 }, true>(self.bytes, 0)?;
        Ok((value as usize, tail))
    }

    pub fn parse_u64(&self) -> Result<u64, IntError> {
        Ok(parse::<{ u64::MAX }, false>(self.bytes, 0)?.0)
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
        Ok(parse::<{ u64::MAX }, false>(self.bytes, value)?.0)
    }
}

fn parse<const MAX: u64, const PREFIX: bool>(
    bytes: &[u8],
    mut value: u64,
) -> Result<(u64, &[u8]), IntError> {
    if bytes.is_empty() {
        return Err(IntError::Empty);
    }

    let checked = value != 0 || bytes.len() > MAX.ilog10() as usize;
    let mut rest = bytes;
    while let Some((&byte, tail)) = rest.split_first() {
        if !byte.is_ascii_digit() {
            if PREFIX && rest.len() != bytes.len() {
                break;
            }
            return Err(IntError::InvalidByte);
        }
        let digit = u64::from(byte - b'0');
        if checked && (value > MAX / 10 || value == MAX / 10 && digit > MAX % 10) {
            return Err(IntError::Overflow);
        }
        value = value * 10 + digit;
        rest = tail;
    }
    Ok((value, rest))
}
