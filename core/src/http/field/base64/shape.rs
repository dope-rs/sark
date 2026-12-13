use core::cell::Cell;

use crate::http::field::base64::{self, Error};

pub(super) struct Shape<'a, T>(&'a [T]);

pub(super) trait Byte {
    fn byte(&self) -> u8;
}

impl Byte for u8 {
    fn byte(&self) -> u8 {
        *self
    }
}

impl Byte for Cell<u8> {
    fn byte(&self) -> u8 {
        self.get()
    }
}

fn strip<T: Byte>(bytes: &[T]) -> Option<&[T]> {
    let (last, head) = bytes.split_last()?;
    (last.byte() == b'=').then_some(head)
}

impl<'a, T: Byte> Shape<'a, T> {
    pub(super) fn new(bytes: &'a [T]) -> Result<Self, Error> {
        let len = bytes.len();
        if let Some(first) = strip(bytes) {
            let body = if let Some(second) = strip(first) {
                if strip(second).is_some() {
                    return Err(Error::Padding {
                        index: len - 3,
                        byte: b'=',
                    });
                }
                second
            } else {
                first
            };
            if !len.is_multiple_of(4) {
                return Err(Error::Length { actual: len });
            }
            Ok(Self(body))
        } else if len % 4 == 1 {
            Err(Error::Length { actual: len })
        } else {
            Ok(Self(bytes))
        }
    }

    pub(super) fn groups(&self) -> &'a [[T; 4]] {
        self.0.as_chunks::<4>().0
    }

    pub(super) fn decoded(&self) -> usize {
        let (full, tail) = self.0.as_chunks::<4>();
        full.len() * 3 + tail.len().saturating_sub(1)
    }

    pub(super) fn check(&self) -> Result<[u8; 2], Error> {
        let (chunks, suffix) = self.0.as_chunks::<16>();
        for (block, bytes) in chunks.iter().enumerate() {
            let valid = bytes.iter().fold(true, |valid, source| {
                let byte = source.byte();
                valid
                    & ((byte.wrapping_sub(b'A') <= 25)
                        | (byte.wrapping_sub(b'a') <= 25)
                        | (byte.wrapping_sub(b'0') <= 9)
                        | (byte == b'+')
                        | (byte == b'/'))
            });
            if !valid {
                for (offset, byte) in bytes.iter().enumerate() {
                    base64::value(byte.byte(), block * 16 + offset)?;
                }
            }
        }
        let (groups, tail) = suffix.as_chunks::<4>();
        for (index, byte) in groups.as_flattened().iter().enumerate() {
            base64::value(byte.byte(), chunks.len() * 16 + index)?;
        }
        let [first, second, rest @ ..] = tail else {
            return Ok([0; 2]);
        };
        let start = self.0.len() - tail.len();
        let a = base64::value(first.byte(), start)?;
        let b = base64::value(second.byte(), start + 1)?;
        let low = if let [third] = rest {
            let byte = third.byte();
            let c = base64::value(byte, start + 2)?;
            if c & 3 != 0 {
                return Err(Error::Padding {
                    index: start + 2,
                    byte,
                });
            }
            (b << 4) | (c >> 2)
        } else {
            if b & 15 != 0 {
                return Err(Error::Padding {
                    index: start + 1,
                    byte: second.byte(),
                });
            }
            0
        };
        Ok([(a << 2) | (b >> 4), low])
    }
}

const _: () = assert!(core::mem::size_of::<Shape<'_, u8>>() == 2 * core::mem::size_of::<usize>());
