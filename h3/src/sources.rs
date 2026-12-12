use std::{array, marker::PhantomData, ops::ControlFlow};

use dope_quic::wire::varint::{Error, VarInt, Width};
use sark_http::field::metadata::integer;

/// Cloneable physical traversal behind one logical byte source. Cloning is a
/// cursor snapshot (indices and borrows only); it never retains payload
/// owners.
pub(crate) trait Chunks<'a>: Clone + Iterator<Item = &'a [u8]> {}

impl<'a, I> Chunks<'a> for I where I: Clone + Iterator<Item = &'a [u8]> {}

pub(crate) enum Form<'a> {
    Contiguous(&'a [u8]),
    Segmented,
}

/// Monotonic logical cursor. Every owner boundary is crossed at most once;
/// snapshots used by literals contain only the physical iterator state.
#[derive(Clone)]
pub(crate) struct Cursor<'a, I: Chunks<'a>> {
    chunks: I,
    current: &'a [u8],
    remaining: usize,
}

impl<'a, I: Chunks<'a>> Cursor<'a, I> {
    pub(crate) fn new(chunks: I, left: usize) -> Self {
        Self {
            chunks,
            current: &[],
            remaining: left,
        }
    }

    fn fill(&mut self) {
        while self.current.is_empty() && self.remaining != 0 {
            let Some(chunk) = self.chunks.next() else {
                self.remaining = 0;
                return;
            };
            self.current = chunk;
        }
    }

    pub(crate) const fn remaining(&self) -> usize {
        self.remaining
    }

    fn front(&mut self) -> &'a [u8] {
        self.fill();
        &self.current[..self.current.len().min(self.remaining)]
    }

    pub(crate) fn peek(&mut self) -> Option<u8> {
        self.front().first().copied()
    }

    pub(crate) fn varint(&mut self) -> Result<VarInt, Error> {
        let mut front = self.front();
        let len = front.len();
        match VarInt::take(&mut front) {
            Ok(value) => {
                self.remaining -= len - front.len();
                self.current = front;
                Ok(value)
            }
            Err(width) => self.split_varint(width),
        }
    }

    fn split_varint(&mut self, width: Width) -> Result<VarInt, Error> {
        let required = width as usize;
        let mut actual = self.remaining;
        if actual >= required {
            let mut bytes = [0; 8];
            actual = self.copy_into(&mut bytes[..required]);
            if actual == required {
                return Ok(VarInt::decode(&bytes)?.0);
            }
        }
        Err(Error::Underflow { actual, required })
    }

    pub(crate) fn advance(&mut self, mut amount: usize) -> usize {
        let total = amount;
        if amount > self.remaining {
            return 0;
        }
        while amount != 0 {
            self.fill();
            if self.current.is_empty() {
                return total - amount;
            }
            let consumed = amount.min(self.current.len());
            let (_, tail) = self.current.split_at(consumed);
            self.current = tail;
            self.remaining -= consumed;
            amount -= consumed;
        }
        total
    }

    pub(crate) fn copy_into(&mut self, mut output: &mut [u8]) -> usize {
        let required = output.len();
        if required > self.remaining {
            return 0;
        }
        while !output.is_empty() {
            self.fill();
            if self.current.is_empty() {
                return required - output.len();
            }
            let copied = output.len().min(self.current.len());
            let (target, rest) = output.split_at_mut(copied);
            let (source, tail) = self.current.split_at(copied);
            target.copy_from_slice(source);
            output = rest;
            self.current = tail;
            self.remaining -= copied;
        }
        required
    }

    pub(crate) fn take(&mut self, len: usize) -> Option<Span<'a, I>> {
        if len > self.remaining {
            return None;
        }
        let mut cursor = self.clone();
        if self.advance(len) != len {
            return None;
        }
        cursor.remaining = len;
        Some(cursor.span())
    }

    pub(crate) fn bounded(mut self, len: usize) -> Option<Self> {
        if len > self.remaining {
            return None;
        }
        self.remaining = len;
        Some(self)
    }

    pub(crate) fn span(self) -> Span<'a, I> {
        Span { cursor: self }
    }

    pub(crate) fn prefixed<const BITS: u8>(
        &mut self,
    ) -> Result<integer::PrefixedInt<BITS>, integer::Error>
    where
        integer::PrefixedInt<BITS>: integer::Width,
    {
        let Some(first) = self.peek() else {
            return Err(integer::Error::NeedMore);
        };
        self.advance(1);
        let max = <integer::PrefixedInt<BITS> as integer::Width>::MAX_PREFIX;
        let prefix = u64::from(first & max as u8);
        if prefix < max {
            return Ok(integer::PrefixedInt::new(prefix));
        }

        let mut number = integer::Continuation::new(max);
        loop {
            let Some(byte) = self.peek() else {
                return Err(integer::Error::NeedMore);
            };
            self.advance(1);
            if let ControlFlow::Break(value) = number.try_push(byte)? {
                return Ok(integer::PrefixedInt::new(value));
            }
        }
    }
}

/// Reusable snapshot of a bounded logical range.
#[derive(Clone)]
pub(crate) struct Span<'a, I: Chunks<'a>> {
    cursor: Cursor<'a, I>,
}

impl<'a, I: Chunks<'a>> Span<'a, I> {
    pub(crate) fn as_slices(&self) -> Option<(&'a [u8], &'a [u8])> {
        let mut cursor = self.cursor.clone();
        let len = cursor.remaining;
        cursor.fill();
        let first = cursor.current;
        if let Some(bytes) = first.get(..len) {
            return Some((bytes, &[]));
        }
        cursor.current = &[];
        cursor.remaining -= first.len();
        cursor.fill();
        Some((first, cursor.current.get(..len - first.len())?))
    }
}

#[derive(Clone)]
pub(crate) struct Bounded<'view, 'a: 'view, I: Chunks<'a>> {
    cursor: Cursor<'a, I>,
    view: PhantomData<&'view [u8]>,
}

impl<'view, 'a, I: Chunks<'a>> Iterator for Bounded<'view, 'a, I> {
    type Item = &'view [u8];

    fn next(&mut self) -> Option<Self::Item> {
        let chunk = self.cursor.front();
        if chunk.is_empty() {
            return None;
        }
        self.cursor.current = &[];
        self.cursor.remaining -= chunk.len();
        Some(chunk)
    }
}

/// Immutable logical bytes whose `len` exactly matches the bytes yielded by `chunks`.
/// The source borrow preserves both; payload and literal ranges are visited in place.
pub(crate) trait Source {
    type Chunks<'a>: Chunks<'a>
    where
        Self: 'a;

    fn len(&self) -> usize;

    fn chunks(&self) -> Self::Chunks<'_>;

    fn form(&self) -> Form<'_> {
        Form::Segmented
    }

    fn cursor(&self) -> Cursor<'_, Self::Chunks<'_>> {
        Cursor::new(self.chunks(), self.len())
    }
}

impl<'a, I: Chunks<'a>> Source for Span<'a, I> {
    type Chunks<'view>
        = Bounded<'view, 'a, I>
    where
        Self: 'view;

    fn len(&self) -> usize {
        self.cursor.remaining
    }

    fn chunks(&self) -> Self::Chunks<'_> {
        Bounded {
            cursor: self.cursor.clone(),
            view: PhantomData,
        }
    }

    fn form(&self) -> Form<'_> {
        let mut cursor = self.cursor.clone();
        cursor.fill();
        match cursor.current.get(..self.cursor.remaining) {
            Some(bytes) => Form::Contiguous(bytes),
            None => Form::Segmented,
        }
    }
}

impl Source for [u8] {
    type Chunks<'a> = array::IntoIter<&'a [u8], 1>;

    fn len(&self) -> usize {
        <[u8]>::len(self)
    }

    fn chunks(&self) -> Self::Chunks<'_> {
        [self].into_iter()
    }

    fn form(&self) -> Form<'_> {
        Form::Contiguous(self)
    }
}
