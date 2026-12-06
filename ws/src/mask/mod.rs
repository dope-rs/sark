use core::mem;

pub(crate) mod raw;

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
        raw::apply(self.0, buf);
        buf
    }

    pub fn apply_next<'buf>(&mut self, buf: &'buf mut [u8]) -> &'buf mut [u8] {
        raw::apply(self.0, buf);
        *self = self.advanced(buf.len());
        buf
    }

    /// Copies and unmasks the common prefix of both slices.
    pub fn copy<'dst>(self, dst: &'dst mut [u8], src: &[u8]) -> &'dst mut [u8] {
        raw::copy(self.0, dst, src)
    }

    pub(crate) fn initializer(self, source: &[u8]) -> raw::Init<'_> {
        raw::Init {
            word: self.0,
            source,
        }
    }
}

const _: () = assert!(mem::size_of::<Key>() == 4);
