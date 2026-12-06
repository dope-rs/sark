//! Allocation-free scans over immutable wire bytes.

use core::{mem, num::NonZero};

const LANE: usize = 16;

mod sealed;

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

    fn token(bytes: &'a [u8]) -> Option<Self> {
        let at = bytes
            .iter()
            .position(|&byte| !super::Error::is_name_byte(byte))?;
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

    pub fn through(self) -> &'a [u8] {
        sealed::split::<true>(self).0
    }

    pub fn tail(self) -> &'a [u8] {
        sealed::split::<false>(self).1
    }

    pub fn suffix(self) -> &'a [u8] {
        sealed::split::<true>(self).1
    }
}

pub(crate) fn split_token(bytes: &[u8]) -> (&[u8], &[u8]) {
    match Match::token(bytes) {
        Some(end) => sealed::split::<false>(end),
        None => (bytes, &[]),
    }
}

#[derive(PartialEq, Eq)]
pub enum Outcome<T> {
    Found(T),
    Invalid { offset: usize, actual: u8 },
    Partial,
}

/// A pointer-sized view over bytes scanned as HTTP/1 field syntax.
#[repr(transparent)]
pub struct Bytes<'a>(&'a [u8]);

impl<'a> Bytes<'a> {
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    pub fn name(&self, start: usize) -> Outcome<(usize, u8)> {
        let Some(rest) = self.0.get(start..) else {
            return Outcome::Partial;
        };
        match locate::<true>(rest) {
            Some((at, byte)) => name_at(start + at, byte),
            None => Outcome::Partial,
        }
    }

    pub fn value(&self, start: usize) -> Outcome<usize> {
        let Some(rest) = self.0.get(start..) else {
            return Outcome::Partial;
        };
        match locate::<false>(rest) {
            Some((at, byte)) => value_at(rest, at, start + at, byte),
            None => Outcome::Partial,
        }
    }

    pub(in crate::field) fn line(&self) -> Outcome<&'a [u8]> {
        match self.value(0) {
            Outcome::Found(cr) => Outcome::Found(Match::found(self.0, cr).prefix()),
            Outcome::Invalid { offset, actual } => Outcome::Invalid { offset, actual },
            Outcome::Partial => Outcome::Partial,
        }
    }
}

fn locate<const NAME: bool>(bytes: &[u8]) -> Option<(usize, u8)> {
    let Some((head, rest)) = bytes.split_first_chunk::<LANE>() else {
        return scalar::<NAME>(bytes);
    };
    if NAME {
        if let Some(found) = scalar::<true>(head) {
            return Some(found);
        }
    } else {
        let bits = mask::<false>(*head);
        if bits != 0 {
            return Some(in_lane(head, bits));
        }
    }
    let (lanes, tail) = rest.as_chunks::<LANE>();
    let (groups, lanes) = lanes.as_chunks::<4>();
    let mut at = LANE;
    for group in groups {
        let [a, b, c, d] = group;
        let masks = [
            mask::<NAME>(*a),
            mask::<NAME>(*b),
            mask::<NAME>(*c),
            mask::<NAME>(*d),
        ];
        if let Some(bits) = NonZero::new(packed(masks)) {
            let (offset, byte) = first(group, bits);
            return Some((at + offset, byte));
        }
        at += 4 * LANE;
    }
    for lane in lanes {
        let bits = mask::<NAME>(*lane);
        if bits != 0 {
            let (offset, byte) = in_lane(lane, bits);
            return Some((at + offset, byte));
        }
        at += LANE;
    }
    let (offset, byte) = scalar::<NAME>(tail)?;
    Some((at + offset, byte))
}

fn is_invalid<const NAME: bool>(byte: u8) -> bool {
    if NAME {
        !super::Error::is_name_byte(byte)
    } else {
        !super::Error::is_text(byte)
    }
}

fn scalar<const NAME: bool>(bytes: &[u8]) -> Option<(usize, u8)> {
    bytes
        .iter()
        .copied()
        .enumerate()
        .find(|&(_at, byte)| is_invalid::<NAME>(byte))
}

/// Lowest byte one nonzero lane mask selects inside that lane.
///
/// A lane mask carries exactly `LANE` bits, so its lowest set bit already names
/// an in-lane index: the byte needs no second range check and no panic path.
fn in_lane(lane: &[u8; LANE], bits: u16) -> (usize, u8) {
    let offset = bits.trailing_zeros() as usize & (LANE - 1);
    (offset, lane[offset])
}

/// Byte-ordered bits of the four lane masks of one group.
fn packed(masks: [u16; 4]) -> u64 {
    let mut bits = 0;
    for (lane, mask) in masks.into_iter().enumerate() {
        bits |= u64::from(mask) << (lane * LANE);
    }
    bits
}

/// Lowest byte one nonzero group mask selects.
///
/// The mask carries one bit per byte, so its lowest set bit names the byte
/// without a second search or a panic path.
fn first(group: &[[u8; LANE]; 4], found: NonZero<u64>) -> (usize, u8) {
    let ordinal = found.trailing_zeros() as usize;
    (ordinal, group[ordinal / LANE][ordinal % LANE])
}

fn mask<const NAME: bool>(lane: [u8; LANE]) -> u16 {
    let flags = lane.map(|byte| u8::from(is_invalid::<NAME>(byte)) << 7);
    let mut bits = 0;
    for (index, chunk) in flags.as_chunks::<8>().0.iter().enumerate() {
        let word = u64::from_le_bytes(*chunk);
        bits |= ((word.wrapping_mul(0x0002_0408_1020_4081) >> 56) as u16) << (index * 8);
    }
    bits
}

fn name_at(pos: usize, byte: u8) -> Outcome<(usize, u8)> {
    if byte == b':' || byte == b'\r' {
        Outcome::Found((pos, byte))
    } else {
        Outcome::Invalid {
            offset: pos,
            actual: byte,
        }
    }
}

fn value_at(bytes: &[u8], offset: usize, pos: usize, byte: u8) -> Outcome<usize> {
    if byte != b'\r' {
        return Outcome::Invalid {
            offset: pos,
            actual: byte,
        };
    }
    let Some(next) = bytes.get(offset + 1) else {
        return Outcome::Partial;
    };
    if *next == b'\n' {
        Outcome::Found(pos)
    } else {
        Outcome::Invalid {
            offset: pos + 1,
            actual: *next,
        }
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
