use crate::http::{field::scan::Match, h1::head::Boundary, method::Known};
use core::num::NonZero;

/// Owner-free progress to the end of one growing start line.
#[derive(Clone, Copy, Default)]
#[repr(transparent)]
pub(in crate::http::h1::head) struct Cursor(u32);

impl Cursor {
    pub(in crate::http::h1::head) fn at(position: usize) -> Self {
        if position >= u32::MAX as usize {
            Self(u32::MAX)
        } else {
            Self(position as u32)
        }
    }

    pub(in crate::http::h1::head) fn scan(
        self,
        owner: &[u8],
        limit: usize,
    ) -> Result<(Self, Option<&[u8]>), Boundary> {
        if self.0 == u32::MAX {
            return Err(Boundary::TooLarge {
                actual: owner.len(),
                limit: u32::MAX as usize - 1,
            });
        }
        let start = self.0 as usize;
        let Some(tail) = owner.get(start..) else {
            return Err(Boundary::Invalid);
        };
        match Match::find(b'\r', tail) {
            None => {
                if owner.len() > limit {
                    return Err(Boundary::TooLarge {
                        actual: owner.len(),
                        limit,
                    });
                }
                Ok((Self(Self::narrow(owner.len())?), None))
            }
            Some(found) => {
                let end = start + found.start();
                let line_end = end + 2;
                if line_end > limit {
                    return Err(Boundary::TooLarge {
                        actual: line_end,
                        limit,
                    });
                }
                match found.suffix().first() {
                    None => Ok((Self(Self::narrow(end)?), None)),
                    Some(lf) => {
                        if *lf != b'\n' {
                            return Err(Boundary::Invalid);
                        }
                        let prefix = owner.get(..line_end).ok_or(Boundary::Invalid)?;
                        Ok((self, Some(prefix)))
                    }
                }
            }
        }
    }

    fn narrow(value: usize) -> Result<u32, Boundary> {
        if value >= u32::MAX as usize {
            return Err(Boundary::TooLarge {
                actual: value,
                limit: u32::MAX as usize - 1,
            });
        }
        Ok(value as u32)
    }
}

const _: () = assert!(core::mem::size_of::<Cursor>() == 4);

pub(super) fn known(bytes: &[u8]) -> Option<(Known, &[u8], NonZero<u8>)> {
    match bytes.strip_prefix(b"GET ") {
        Some(tail) => Some((Known::Get, tail, NonZero::<u8>::MIN.saturating_add(3))),
        None => other_method(bytes),
    }
}

fn other_method(input: &[u8]) -> Option<(Known, &[u8], NonZero<u8>)> {
    use Known::{Connect, Delete, Head, Options, Patch, Post, Put};

    fn token<'a, const N: usize>(
        input: &'a [u8],
        literal: &[u8; N],
        method: Known,
    ) -> Option<(Known, &'a [u8], NonZero<u8>)> {
        let tail = input.strip_prefix(literal)?;
        let first = NonZero::<u8>::MIN.saturating_add(1 + N as u8);
        Some((method, tail, first))
    }

    let (first, rest) = input.split_first_chunk::<2>()?;
    match first {
        b"PO" => token(rest, b"ST ", Post),
        b"PU" => token(rest, b"T ", Put),
        b"PA" => token(rest, b"TCH ", Patch),
        b"DE" => token(rest, b"LETE ", Delete),
        b"HE" => token(rest, b"AD ", Head),
        b"OP" => token(rest, b"TIONS ", Options),
        b"CO" => token(rest, b"NNECT ", Connect),
        _ => None,
    }
}
