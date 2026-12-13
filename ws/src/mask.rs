use core::mem;
use o3::{alloc, buffer::write};

const LANE: usize = 16;
const ALIGN_MIN: usize = 384;

/// A WebSocket masking key stored in native word order.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Key(u32);

impl Key {
    pub const fn new(bytes: [u8; 4]) -> Self {
        Self(u32::from_ne_bytes(bytes))
    }

    pub const fn advanced(self, offset: usize) -> Self {
        let shift = (offset as u32).wrapping_mul(8);
        Self(u32::from_le(self.0.to_le().rotate_right(shift)))
    }

    pub fn apply(self, buf: &mut [u8]) -> &mut [u8] {
        let len = buf.len();
        let align = buf.as_ptr().align_offset(LANE);
        (&mut *buf).mask(self, len, align);
        buf
    }

    pub(crate) fn try_copy(self, out: &mut Vec<u8>, source: &[u8]) -> Result<(), alloc::Error> {
        let mut pair = write::Pair::from(write::Suffix::try_reserve(out, source)?);
        self.copy(pair.parts());
        pair.append();
        Ok(())
    }

    pub(crate) fn copy(self, parts: write::Parts<'_, '_>) {
        let len = parts.len();
        let align = parts.align_offset::<LANE>();
        parts.mask(self, len, align);
    }

    fn xor<const N: usize>(self, mut bytes: [u8; N]) -> [u8; N] {
        let (words, tail) = bytes.as_chunks_mut::<4>();
        for word in words {
            *word = (u32::from_ne_bytes(*word) ^ self.0).to_ne_bytes();
        }
        for (byte, key) in tail.iter_mut().zip(self.0.to_ne_bytes()) {
            *byte ^= key;
        }
        bytes
    }
}

trait Span: Sized {
    fn lead(&mut self, key: Key, len: usize);
    fn groups<const N: usize>(&mut self, key: Key);

    fn mask(mut self, mut key: Key, mut len: usize, align: usize) {
        if len >= ALIGN_MIN && (1..LANE).contains(&align) {
            self.lead(key, align);
            key = key.advanced(align);
            len -= align;
        }
        self.groups::<64>(key);
        self.groups::<LANE>(key);
        self.tail(key, len);
    }

    fn tail(mut self, key: Key, len: usize) {
        self.groups::<8>(key);
        self.groups::<4>(key);
        self.groups::<2>(key);
        self.groups::<1>(key.advanced(len & 2));
    }
}

impl Span for &mut [u8] {
    fn lead(&mut self, key: Key, len: usize) {
        let (lead, rest) = mem::take(self).split_at_mut(len);
        *self = rest;
        lead.tail(key, len);
    }

    fn groups<const N: usize>(&mut self, key: Key) {
        let (blocks, rest) = mem::take(self).as_chunks_mut::<N>();
        for block in blocks {
            *block = key.xor(*block);
        }
        *self = rest;
    }
}

impl Span for write::Parts<'_, '_> {
    fn lead(&mut self, key: Key, len: usize) {
        self.prefix(len).tail(key, len);
    }

    fn groups<const N: usize>(&mut self, key: Key) {
        while let Some((block, grant)) = self.take::<N>() {
            grant.write(key.xor(*block));
        }
    }
}

const _: () = assert!(mem::size_of::<Key>() == 4);
