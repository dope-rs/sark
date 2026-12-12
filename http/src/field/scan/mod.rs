//! Allocation-free scans over immutable wire bytes.

use core::{mem, num::NonZero};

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
    pub fn find(byte: u8, bytes: &'a [u8]) -> Option<Self> {
        let at = memchr::memchr(byte, bytes)?;
        Some(Self::found(bytes, at))
    }

    pub fn find2(first: u8, second: u8, bytes: &'a [u8]) -> Option<Self> {
        let at = memchr::memchr2(first, second, bytes)?;
        Some(Self::found(bytes, at))
    }

    fn found(bytes: &'a [u8], at: usize) -> Self {
        Self {
            bytes,
            end: NonZero::<usize>::MIN.saturating_add(at),
        }
    }

    pub const fn start(self) -> usize {
        self.end.get() - 1
    }

    pub const fn end(self) -> NonZero<usize> {
        self.end
    }

    pub fn byte(self) -> u8 {
        *sealed::byte(self)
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

pub(crate) fn after<const CLASS: u8>(bytes: &[u8]) -> &[u8] {
    sealed::cut::<CLASS>(bytes).1
}

/// The first name boundary and the first value boundary after its colon.
pub(crate) fn colon<const LEFT: u8, const RIGHT: u8>(
    bytes: &[u8],
    started: bool,
) -> (&[u8], &[u8]) {
    let name = if let Some((lane, more)) = bytes.split_first_chunk::<16>() {
        if let Some(at) = Lane::new::<LEFT, 16>(lane).first::<16>() {
            let name = &bytes[at..];
            if lane[at] != b':' || (at == 0 && !started) {
                return (name, name);
            }
            let end = match Lane::next::<RIGHT>(lane, at) {
                Some(n) => &bytes[n..],
                None => after::<RIGHT>(more),
            };
            return (name, end);
        }
        after::<LEFT>(more)
    } else {
        after::<LEFT>(bytes)
    };
    match name {
        [b':', value @ ..] if started || name.len() != bytes.len() => (name, after::<RIGHT>(value)),
        _ => (name, name),
    }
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

    pub(crate) fn token(self) -> (&'a [u8], &'a [u8]) {
        sealed::cut::<NAME>(self.0)
    }

    pub fn name(&self, start: usize) -> Outcome<(usize, u8)> {
        let Some(rest) = self.0.get(start..) else {
            return Outcome::Partial;
        };
        let at = first_stop::<NAME>(rest);
        match rest.get(at) {
            Some(&byte) if matches!(byte, b':' | b'\r') => Outcome::Found((start + at, byte)),
            Some(&actual) => Outcome::Invalid {
                offset: start + at,
                actual,
            },
            None => Outcome::Partial,
        }
    }

    pub fn value(&self, start: usize) -> Outcome<usize> {
        let Some(rest) = self.0.get(start..) else {
            return Outcome::Partial;
        };
        let at = first_stop::<VALUE>(rest);
        match rest.get(at) {
            Some(b'\r') => match rest.get(at + 1) {
                Some(b'\n') => Outcome::Found(start + at),
                Some(&actual) => Outcome::Invalid {
                    offset: start + at + 1,
                    actual,
                },
                None => Outcome::Partial,
            },
            Some(&actual) => Outcome::Invalid {
                offset: start + at,
                actual,
            },
            None => Outcome::Partial,
        }
    }

    pub(in crate::field) fn line(&self) -> Outcome<&'a [u8]> {
        match self.value(0) {
            Outcome::Found(end) => Outcome::Found(&self.0[..end]),
            Outcome::Invalid { offset, actual } => Outcome::Invalid { offset, actual },
            Outcome::Partial => Outcome::Partial,
        }
    }
}

const NAME: u8 = 1;
const VALUE: u8 = 2;
pub(crate) const REGISTERED: u8 = 4;
pub(crate) const DIGITS: u8 = 8;
pub(crate) const PATH: u8 = 16;
pub(crate) const QUERY: u8 = 32;
pub(crate) const COMPONENT: u8 = 64;

const CLASSES: [u8; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < table.len() {
        let byte = i as u8;
        let reg_name = crate::uri::is_reg_byte(byte);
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

fn first_stop<const CLASS: u8>(bytes: &[u8]) -> usize {
    if matches!(CLASS, NAME | VALUE) {
        let (lanes, tail) = bytes.as_chunks::<16>();
        let mut at = 0;
        for lane in lanes {
            if let Some(offset) = Lane::new::<CLASS, 16>(lane).first::<16>() {
                return at + offset;
            }
            at += 16;
        }
        return at + boundary::<CLASS>(tail).unwrap_or(tail.len());
    }
    let (mut at, more) = if let Some((head, more)) = bytes.split_first_chunk::<16>() {
        if let Some(n) = Lane::new::<CLASS, 16>(head).first::<16>() {
            return n;
        }
        (16, more)
    } else {
        (0, bytes)
    };
    let (lanes, partial) = more.as_chunks::<16>();
    let (groups, tail) = lanes.as_chunks::<4>();
    for group in groups {
        if let Some(n) = Lane::group::<CLASS>(group) {
            return at + n;
        }
        at += 64;
    }
    for lane in tail {
        if let Some(n) = Lane::new::<CLASS, 16>(lane).first::<16>() {
            return at + n;
        }
        at += 16;
    }
    let rest = if let Some((lane, rest)) = partial.split_first_chunk::<8>() {
        if let Some(n) = Lane::new::<CLASS, 8>(lane).first::<8>() {
            return at + n;
        }
        at += 8;
        rest
    } else {
        partial
    };
    match boundary::<CLASS>(rest) {
        Some(n) => at + n,
        None => bytes.len(),
    }
}

fn first(masks: impl IntoIterator<Item = Lane>) -> Option<usize> {
    for (i, mask) in masks.into_iter().enumerate() {
        if let Some(n) = mask.first::<16>() {
            return Some(i * 16 + n);
        }
    }
    None
}

fn boundary<const CLASS: u8>(bytes: &[u8]) -> Option<usize> {
    bytes.iter().position(|&byte| match CLASS {
        NAME => !super::Error::is_name_byte(byte),
        VALUE => (byte < b' ' && byte != b'\t') || byte == 0x7f,
        DIGITS => !byte.is_ascii_digit(),
        _ => CLASSES[usize::from(byte)] & CLASS == 0,
    })
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::size_of::<Bytes<'_>>() == 2 * word);
    assert!(mem::size_of::<Outcome<usize>>() == 2 * word);
    assert!(mem::size_of::<Outcome<(usize, u8)>>() == 3 * word);
    assert!(mem::size_of::<Match<'_>>() == 3 * word);
    assert!(mem::size_of::<Option<Match<'_>>>() == 3 * word);
};
