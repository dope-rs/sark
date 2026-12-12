use std::{num::NonZero, slice};

use o3::buffer::storage;

use crate::{
    Error, Nesting,
    segment::{
        self,
        input::{Input, Position},
    },
};

mod replay;
pub(super) use replay::Replay;

#[derive(Clone, Copy)]
pub(super) struct Cursor {
    pub(super) absolute: usize,
    pub(super) segment: Position,
    local: usize,
}

pub(super) struct Span {
    pub(super) start: Cursor,
    pub(super) end: usize,
}

impl Span {
    pub(super) fn len(&self) -> usize {
        self.end - self.start.absolute
    }

    pub(super) fn content<const QUOTED: bool>(&self, input: &Input<'_>) -> crate::Result<Cursor> {
        let mut cursor = self.start;
        if QUOTED {
            let chunk = self.start.chunk(input).ok_or(Error::Invalid)?;
            let quote = chunk.bytes().first_chunk::<1>().ok_or(Error::Invalid)?;
            cursor.advance(chunk.advance(quote));
        }
        Ok(cursor)
    }

    pub(super) fn project<const QUOTED: bool>(
        &self,
        input: &Input<'_>,
    ) -> crate::Result<storage::Shared> {
        let trim = usize::from(QUOTED);
        let Some(len) = NonZero::new(self.len() - 2 * trim) else {
            return Ok(storage::Shared::new());
        };
        let mut position = self.start.segment;
        let (mut tail, mut last) = position
            .tail(input, self.start.local)
            .ok_or(Error::Invalid)?;
        if QUOTED {
            tail = tail.get(1..tail.len()).ok_or(Error::Invalid)?;
            if tail.is_empty() {
                position = position.next(last);
                (tail, last) = position.tail(input, 0).ok_or(Error::Invalid)?;
            }
        }
        if let Some(view) = tail.get(0..len.get()) {
            return match view.try_own().map_err(Error::Retain)? {
                Some(shared) => Ok(shared),
                None => storage::Shared::try_copy(view.as_slice()).map_err(Error::from),
            };
        }
        segment::raw::copy(position.next(last), input, tail.as_slice(), len)
    }
}

pub(super) struct Chunk<'a> {
    bytes: &'a [u8],
    group_end: bool,
}

pub(super) struct Advance {
    bytes: usize,
    movement: Movement,
}

enum Movement {
    Bytes,
    Row,
    Group,
}

impl<'a> Chunk<'a> {
    pub(super) fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    pub(super) fn read(self) -> Option<(u8, Advance)> {
        let byte = self.bytes.first()?;
        Some((*byte, self.advance(slice::from_ref(byte))))
    }

    /// Advances over a prefix of this chunk's bytes, as required of each caller.
    pub(super) fn advance(self, skipped: &[u8]) -> Advance {
        Advance {
            bytes: skipped.len(),
            movement: if skipped.len() != self.bytes.len() {
                Movement::Bytes
            } else if self.group_end {
                Movement::Group
            } else {
                Movement::Row
            },
        }
    }
}

impl Cursor {
    pub(super) const fn new() -> Self {
        Self {
            absolute: 0,
            segment: Position::START,
            local: 0,
        }
    }

    pub(super) fn relative(self, origin: &Self) -> Self {
        Self {
            absolute: self.absolute - origin.absolute,
            segment: self.segment.relative(origin.segment),
            local: if self.segment == origin.segment {
                self.local - origin.local
            } else {
                self.local
            },
        }
    }

    pub(super) fn needs_copy(&self, input: &Input<'_>, len: usize) -> Option<bool> {
        let (tail, _) = self.segment.tail(input, self.local)?;
        Some(len > tail.len() || tail.source().scope().is_some())
    }

    pub(super) fn try_own(
        &self,
        input: &Input<'_>,
        len: usize,
    ) -> crate::Result<Option<storage::Shared>> {
        if len == 0 {
            return Ok(Some(storage::Shared::new()));
        }
        let (tail, _) = self.segment.tail(input, self.local).ok_or(Error::Invalid)?;
        let Some(view) = tail.get(0..len) else {
            return Ok(None);
        };
        view.try_own().map_err(Error::Retain)
    }

    pub(super) fn compound(
        &mut self,
        input: &Input<'_>,
        nesting: &mut Nesting,
        budget: &mut usize,
    ) -> crate::Result<bool> {
        let chunk = self.chunk(input).ok_or(Error::Invalid)?;
        let bytes = chunk.bytes();
        let span = &bytes[..bytes.len().min(*budget)];
        let end = nesting.finish_in(span)?;
        let consumed = end.unwrap_or(span.len());
        self.advance(chunk.advance(&bytes[..consumed]));
        *budget -= consumed;
        Ok(end.is_some())
    }

    pub(super) fn read(&self, input: &Input<'_>) -> Option<(u8, Advance)> {
        self.chunk(input)?.read()
    }

    pub(super) fn chunk<'a>(&self, input: &'a Input<'_>) -> Option<Chunk<'a>> {
        let (tail, last) = self.segment.tail(input, self.local)?;
        Some(Chunk {
            bytes: tail.as_slice(),
            group_end: last,
        })
    }

    pub(super) fn advance(&mut self, advance: Advance) {
        self.absolute += advance.bytes;
        match advance.movement {
            Movement::Bytes => self.local += advance.bytes,
            Movement::Row => {
                self.segment = self.segment.next(false);
                self.local = 0;
            }
            Movement::Group => {
                self.segment = self.segment.next(true);
                self.local = 0;
            }
        }
    }
}
