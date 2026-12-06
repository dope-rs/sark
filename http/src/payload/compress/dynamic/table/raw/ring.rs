use core::ptr;

use crate::field::metadata::map::record::Span;

#[derive(Clone, Copy)]
pub(in crate::payload::compress::dynamic) struct Ring<'a>(&'a [u8]);

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::payload::compress::dynamic) struct Cursor(u32);

impl Cursor {
    pub(in crate::payload::compress::dynamic) const ZERO: Self = Self(0);

    pub(in crate::payload::compress::dynamic) const fn index(self) -> usize {
        self.0 as usize
    }

    pub(in crate::payload::compress::dynamic) const fn into_u32(self) -> u32 {
        self.0
    }

    pub(in crate::payload::compress::dynamic) const fn distance(
        self,
        end: Self,
        capacity: u32,
    ) -> u32 {
        if end.0 >= self.0 {
            end.0 - self.0
        } else {
            capacity - self.0 + end.0
        }
    }

    pub(in crate::payload::compress::dynamic) const fn advance(
        self,
        len: usize,
        capacity: usize,
    ) -> Self {
        let start = self.index();
        let tail = capacity - start;
        let next = if len >= tail { len - tail } else { start + len };
        Self(next as u32)
    }
}

impl<'a> Ring<'a> {
    pub(in crate::payload::compress::dynamic) const fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    pub(in crate::payload::compress::dynamic::table) const fn len(self) -> usize {
        self.0.len()
    }

    pub(in crate::payload::compress::dynamic) fn span(
        self,
        start: Cursor,
        len: usize,
    ) -> Option<Span<'a>> {
        if len != 0 && (start.index() >= self.0.len() || len > self.0.len()) {
            return None;
        }
        Some(self.stored(start, len))
    }

    pub(in crate::payload::compress::dynamic) fn stored(
        self,
        start: Cursor,
        len: usize,
    ) -> Span<'a> {
        if len == 0 {
            return Span::from_slice(&[]);
        }
        let start = start.index();
        let first = len.min(self.0.len() - start);
        // SAFETY: span checks these bounds; other callers retain this ring's live
        // Slot/Size or a checked shrink of an admitted insertion. Nonempty spans
        // have start < arena length and len <= arena length, bounding both segments.
        unsafe {
            Span::new(
                self.0.get_unchecked(start..start + first),
                self.0.get_unchecked(..len - first),
            )
        }
    }
}

const _: () = assert!(core::mem::size_of::<Ring<'_>>() == 2 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Cursor>() == core::mem::size_of::<u32>());

pub(in crate::payload::compress::dynamic) struct Buf<'a>(&'a mut [u8]);

impl<'a> Buf<'a> {
    pub(in crate::payload::compress::dynamic) const fn new(bytes: &'a mut [u8]) -> Self {
        Self(bytes)
    }

    pub(in crate::payload::compress::dynamic) fn write(
        &mut self,
        start: Cursor,
        bytes: &[u8],
    ) -> Cursor {
        if bytes.is_empty() {
            return start;
        }
        let first = bytes.len().min(self.0.len() - start.index());
        let target = self.0.as_mut_ptr();
        // SAFETY: the admitted write fits the ring. External bytes cannot
        // overlap its exclusive borrow.
        unsafe {
            ptr::copy_nonoverlapping(bytes.as_ptr(), target.add(start.index()), first);
            if first < bytes.len() {
                ptr::copy_nonoverlapping(bytes.as_ptr().add(first), target, bytes.len() - first);
            }
        }
        start.advance(bytes.len(), self.0.len())
    }
}

const _: () = assert!(core::mem::size_of::<Buf<'_>>() == 2 * core::mem::size_of::<usize>());
