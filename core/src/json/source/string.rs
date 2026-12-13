use std::{convert::Infallible, marker::PhantomData};

use crate::json::{self, Error, bytes::sealed::escape};

#[derive(Clone, Copy)]
pub(in crate::json) enum Checked<const UTF8: bool = true> {}

/// Internal replay mode; its enclosing owner state retains the admitted range.
#[derive(Clone, Copy)]
pub(in crate::json) enum Admitted {}

pub(in crate::json) trait Validation {
    type Error;
    const CHECK: bool;
    const UTF8: bool = Self::CHECK;
    fn require(valid: bool) -> Result<(), Self::Error>;
}

impl<const UTF8: bool> Validation for Checked<UTF8> {
    type Error = Error;
    const CHECK: bool = true;
    const UTF8: bool = UTF8;
    fn require(valid: bool) -> json::Result<()> {
        if valid { Ok(()) } else { Err(Error::Invalid) }
    }
}

impl Validation for Admitted {
    type Error = Infallible;
    const CHECK: bool = false;
    fn require(_: bool) -> Result<(), Infallible> {
        Ok(())
    }
}

/// Incremental string grammar, independent of the backing owner and segment boundaries.
#[derive(Clone, Copy)]
pub(in crate::json) struct String<M = Checked, const LENGTH: bool = false> {
    escape: Escape,
    utf8: Utf8,
    removed: usize,
    mode: PhantomData<M>,
}

/// String traversal bound to an input that either needs admission or already has it.
#[derive(Clone, Copy)]
pub(in crate::json) enum Scan<const LENGTH: bool = true> {
    Checked(String<Checked, LENGTH>),
    Admitted(String<Admitted, LENGTH>),
}

impl<const LENGTH: bool> Scan<LENGTH> {
    pub(in crate::json) fn new(admitted: bool) -> Self {
        if admitted {
            Self::Admitted(String::new())
        } else {
            Self::Checked(String::new())
        }
    }

    pub(in crate::json) fn skip<'a>(&self, chunk: &'a [u8]) -> &'a [u8] {
        match self {
            Self::Checked(string) => string.skip(chunk),
            Self::Admitted(string) => string.skip(chunk),
        }
    }

    pub(in crate::json) fn step(&mut self, byte: u8) -> json::Result<Option<Decoded>> {
        match self {
            Self::Checked(string) => string.step(byte),
            Self::Admitted(string) => {
                if matches!(string.escape, Escape::Plain) && byte == b'"' {
                    return Ok(None);
                }
                Ok(Some(string.decode(byte)))
            }
        }
    }
}

impl Scan<true> {
    pub(in crate::json) fn removed(&self) -> usize {
        match self {
            Self::Checked(string) => string.removed(),
            Self::Admitted(string) => string.removed(),
        }
    }
}

#[derive(Clone, Copy)]
enum Escape {
    Plain,
    Start,
    Hex { value: u16, left: u8, high: u16 },
    Slash(u16),
    Unicode(u16),
}

#[derive(Clone, Copy)]
struct Utf8 {
    left: u8,
    min: u8,
    max: u8,
}

pub(in crate::json) struct Decoded {
    bytes: [u8; 4],
    len: u8,
}

impl Decoded {
    fn empty() -> Self {
        Self {
            bytes: [0; 4],
            len: 0,
        }
    }

    fn byte(byte: u8) -> Self {
        Self {
            bytes: [byte, 0, 0, 0],
            len: 1,
        }
    }

    fn scalar(value: u32) -> Self {
        if value < 0x80 {
            Self::byte(value as u8)
        } else if value < 0x800 {
            Self {
                bytes: [
                    (0xc0 | (value >> 6)) as u8,
                    (0x80 | (value & 0x3f)) as u8,
                    0,
                    0,
                ],
                len: 2,
            }
        } else if value < 0x10000 {
            Self {
                bytes: [
                    (0xe0 | (value >> 12)) as u8,
                    (0x80 | ((value >> 6) & 0x3f)) as u8,
                    (0x80 | (value & 0x3f)) as u8,
                    0,
                ],
                len: 3,
            }
        } else {
            Self {
                bytes: [
                    (0xf0 | (value >> 18)) as u8,
                    (0x80 | ((value >> 12) & 0x3f)) as u8,
                    (0x80 | ((value >> 6) & 0x3f)) as u8,
                    (0x80 | (value & 0x3f)) as u8,
                ],
                len: 4,
            }
        }
    }

    pub(in crate::json) fn as_slice(&self) -> &[u8] {
        &self.bytes[..usize::from(self.len)]
    }

    pub(super) fn into_parts(self) -> (u32, u8) {
        (u32::from_le_bytes(self.bytes), self.len)
    }
}

impl<M> String<M, true> {
    pub(in crate::json) const fn removed(&self) -> usize {
        self.removed
    }
}

impl<const UTF8: bool, const LENGTH: bool> String<Checked<UTF8>, LENGTH> {
    pub(in crate::json) fn step(&mut self, byte: u8) -> json::Result<Option<Decoded>> {
        if matches!(self.escape, Escape::Plain) && (!UTF8 || self.utf8.left == 0) && byte == b'"' {
            return Ok(None);
        }
        self.content(byte).map(Some)
    }
}

impl<const LENGTH: bool> String<Admitted, LENGTH> {
    pub(in crate::json) fn decode(&mut self, byte: u8) -> Decoded {
        match self.content(byte) {
            Ok(decoded) => decoded,
            Err(error) => match error {},
        }
    }
}

impl<M: Validation, const LENGTH: bool> String<M, LENGTH> {
    pub(in crate::json) const fn new() -> Self {
        Self {
            escape: Escape::Plain,
            utf8: Utf8 {
                left: 0,
                min: 0x80,
                max: 0xbf,
            },
            removed: 0,
            mode: PhantomData,
        }
    }

    /// Returns an admitted plain run that leaves every state field unchanged.
    pub(in crate::json) fn skip<'a>(&self, chunk: &'a [u8]) -> &'a [u8] {
        self.split(chunk).0
    }

    pub(in crate::json) fn split<'a>(&self, chunk: &'a [u8]) -> (&'a [u8], &'a [u8]) {
        if !matches!(self.escape, Escape::Plain) || (M::UTF8 && self.utf8.left != 0) {
            return (&chunk[..0], chunk);
        }
        escape::split_plain::<M>(chunk)
    }

    fn content(&mut self, byte: u8) -> Result<Decoded, M::Error> {
        let output = match self.escape {
            Escape::Plain => {
                if M::UTF8 && self.utf8.left != 0 {
                    M::require(byte >= self.utf8.min && byte <= self.utf8.max)?;
                    self.utf8.left -= 1;
                    self.utf8.min = 0x80;
                    self.utf8.max = 0xbf;
                    Decoded::byte(byte)
                } else if byte == b'\\' {
                    self.escape = Escape::Start;
                    Decoded::empty()
                } else if byte < 0x80 || !M::UTF8 {
                    M::require(byte >= 0x20)?;
                    Decoded::byte(byte)
                } else {
                    let (left, min, max) = match byte {
                        0xc2..=0xdf => (1, 0x80, 0xbf),
                        0xe0 => (2, 0xa0, 0xbf),
                        0xe1..=0xec | 0xee..=0xef => (2, 0x80, 0xbf),
                        0xed => (2, 0x80, 0x9f),
                        0xf0 => (3, 0x90, 0xbf),
                        0xf1..=0xf3 => (3, 0x80, 0xbf),
                        0xf4 => (3, 0x80, 0x8f),
                        _ => {
                            M::require(false)?;
                            (0, 0, 0)
                        }
                    };
                    self.utf8 = Utf8 { left, min, max };
                    Decoded::byte(byte)
                }
            }
            Escape::Start => {
                if byte == b'u' {
                    self.escape = Escape::Hex {
                        value: 0,
                        left: 4,
                        high: 0,
                    };
                    Decoded::empty()
                } else {
                    let decoded = match byte {
                        b'"' | b'\\' | b'/' => byte,
                        b'b' => 0x08,
                        b'f' => 0x0c,
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        _ => {
                            M::require(false)?;
                            0
                        }
                    };
                    self.escape = Escape::Plain;
                    Decoded::byte(decoded)
                }
            }
            Escape::Hex { value, left, high } => {
                M::require(byte.is_ascii_hexdigit())?;
                let digit = (byte & 0x0f) + 9 * (byte >> 6);
                let value = (value << 4) | u16::from(digit);
                if left != 1 {
                    self.escape = Escape::Hex {
                        value,
                        left: left - 1,
                        high,
                    };
                    Decoded::empty()
                } else if high != 0 {
                    M::require((0xdc00..=0xdfff).contains(&value))?;
                    self.escape = Escape::Plain;
                    Decoded::scalar(
                        0x10000 + ((u32::from(high & 0x03ff) << 10) | u32::from(value & 0x03ff)),
                    )
                } else if (0xd800..=0xdbff).contains(&value) {
                    self.escape = Escape::Slash(value);
                    Decoded::empty()
                } else {
                    self.escape = Escape::Plain;
                    M::require(!(0xdc00..=0xdfff).contains(&value))?;
                    Decoded::scalar(u32::from(value))
                }
            }
            Escape::Slash(high) => {
                M::require(byte == b'\\')?;
                self.escape = Escape::Unicode(high);
                Decoded::empty()
            }
            Escape::Unicode(high) => {
                M::require(byte == b'u')?;
                self.escape = Escape::Hex {
                    value: 0,
                    left: 4,
                    high,
                };
                Decoded::empty()
            }
        };
        if LENGTH {
            self.removed += 1;
            self.removed -= usize::from(output.len);
        }
        Ok(output)
    }
}

const _: () = assert!(size_of::<String<Admitted>>() == size_of::<String>());
