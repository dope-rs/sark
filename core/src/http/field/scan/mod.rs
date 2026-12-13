//! Allocation-free scans over immutable wire bytes.

use core::{mem, num::NonZero};

use crate::http::uri;

mod sealed;

cfg_select! {
    all(target_arch = "aarch64", target_feature = "neon") => {
        mod aarch64;
        use aarch64::Lane;
    }
    all(target_arch = "x86_64", target_feature = "sse2") => {
        mod x86_64;
        use x86_64::Lane;
    }
    _ => {
        mod scalar;
        use scalar::Lane;
    }
}

/// One forward-search match retained with its immutable source.
#[derive(Clone, Copy)]
pub struct Match<'a> {
    bytes: &'a [u8],
    end: NonZero<usize>,
}

impl<'a> Match<'a> {
    pub fn find_end(byte: u8, bytes: &[u8]) -> Option<NonZero<usize>> {
        NonZero::new(memchr::memchr(byte, bytes)? + 1)
    }

    pub fn find(byte: u8, bytes: &'a [u8]) -> Option<Self> {
        Some(Self {
            bytes,
            end: Self::find_end(byte, bytes)?,
        })
    }

    pub fn find2(first: u8, second: u8, bytes: &'a [u8]) -> Option<Self> {
        Some(Self {
            bytes,
            end: NonZero::new(memchr::memchr2(first, second, bytes)? + 1)?,
        })
    }

    pub const fn start(self) -> usize {
        self.end.get() - 1
    }

    pub const fn end(self) -> NonZero<usize> {
        self.end
    }

    pub fn byte(self) -> u8 {
        sealed::split::<true>(self).0[self.start()]
    }

    pub fn prefix(self) -> &'a [u8] {
        sealed::split::<false>(self).0
    }

    pub fn tail(self) -> &'a [u8] {
        sealed::split::<false>(self).1
    }

    pub fn suffix(self) -> &'a [u8] {
        sealed::split::<true>(self).1
    }
}

pub(in crate::http) fn after<const CLASS: u8>(bytes: &[u8]) -> &[u8] {
    sealed::cut::<CLASS, NONE>(bytes, 0).1
}

/// The first name boundary and the first value boundary after its colon.
pub(in crate::http) fn colon(bytes: &[u8], started: bool) -> (&[u8], &[u8]) {
    sealed::cut::<REGISTERED, DIGITS>(bytes, usize::from(!started))
}

#[derive(PartialEq, Eq)]
pub enum Outcome<T> {
    Found(T),
    Invalid { offset: usize, actual: u8 },
    Partial,
}

/// Borrowed HTTP/1 field bytes.
#[repr(transparent)]
pub struct Bytes<'a>(&'a [u8]);

impl<'a> Bytes<'a> {
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    pub(in crate::http) fn token(self) -> (&'a [u8], &'a [u8]) {
        sealed::cut::<NAME, NONE>(self.0, 0)
    }

    pub fn name(&self, start: usize) -> Outcome<(usize, u8)> {
        let Some(rest) = self.0.get(start..) else {
            return Outcome::Partial;
        };
        let (name, tail) = Self::new(rest).token();
        let at = name.len();
        match tail.first() {
            Some(&byte) if matches!(byte, b':' | b'\r') => Outcome::Found((start + at, byte)),
            Some(&actual) => Outcome::Invalid {
                offset: start + at,
                actual,
            },
            None => Outcome::Partial,
        }
    }

    pub fn value(&self, start: usize) -> Outcome<usize> {
        let mut bytes = self.0;
        Self::take_value(&mut bytes, start)
    }

    pub(in crate::http) fn take_value(bytes: &mut &'a [u8], start: usize) -> Outcome<usize> {
        let input = *bytes;
        let Some(rest) = input.get(start..) else {
            return Outcome::Partial;
        };
        let (value, tail) = sealed::cut::<VALUE, NONE>(rest, 0);
        let offset = start + value.len();
        match tail {
            [b'\r', b'\n', after @ ..] => {
                *bytes = after;
                Outcome::Found(offset)
            }
            [b'\r', actual, ..] => Outcome::Invalid {
                offset: offset + 1,
                actual: *actual,
            },
            [] | [b'\r'] => Outcome::Partial,
            [actual, ..] => Outcome::Invalid {
                offset,
                actual: *actual,
            },
        }
    }

    pub(super) fn line(&self) -> Outcome<&'a [u8]> {
        match self.value(0) {
            Outcome::Found(end) => Outcome::Found(&self.0[..end]),
            Outcome::Invalid { offset, actual } => Outcome::Invalid { offset, actual },
            Outcome::Partial => Outcome::Partial,
        }
    }
}

const NONE: u8 = 0;
const NAME: u8 = 1;
const VALUE: u8 = 2;
pub(in crate::http) const REGISTERED: u8 = 4;
pub(in crate::http) const DIGITS: u8 = 8;
pub(in crate::http) const PATH: u8 = 16;
pub(in crate::http) const QUERY: u8 = 32;
pub(in crate::http) const COMPONENT: u8 = 64;

const CLASSES: [u8; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < table.len() {
        let byte = i as u8;
        let reg_name = uri::is_reg_byte(byte);
        let path = reg_name || matches!(byte, b'/' | b':' | b'@');
        table[i] = ((reg_name as u8) * REGISTERED)
            | ((path as u8) * PATH)
            | (((path || byte == b'?') as u8) * QUERY)
            | ((((path && byte != b'&') || byte == b'?') as u8) * COMPONENT);
        i += 1;
    }
    table
};

pub(crate) const fn is_query_byte(byte: u8) -> bool {
    CLASSES[byte as usize] & QUERY != 0
}

fn first(masks: impl Iterator<Item = Option<usize>>) -> Option<usize> {
    for (i, mask) in masks.enumerate() {
        if let Some(n) = mask {
            return Some(i * 16 + n);
        }
    }
    None
}

fn is_stop<const CLASS: u8>(&byte: &u8) -> bool {
    match CLASS {
        NAME => !super::Error::is_name_byte(byte),
        VALUE => (byte < b' ' && byte != b'\t') || byte == 0x7f,
        DIGITS => !byte.is_ascii_digit(),
        _ => CLASSES[usize::from(byte)] & CLASS == 0,
    }
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::size_of::<Bytes<'_>>() == 2 * word);
    assert!(mem::size_of::<Outcome<usize>>() == 2 * word);
    assert!(mem::size_of::<Outcome<(usize, u8)>>() == 3 * word);
    assert!(mem::size_of::<Match<'_>>() == 3 * word);
    assert!(mem::size_of::<Option<Match<'_>>>() == 3 * word);
};
