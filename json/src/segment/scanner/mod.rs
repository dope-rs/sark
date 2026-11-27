use std::{mem, num::NonZero, ops::ControlFlow, task::Poll};

use o3::buffer::segments;

use crate::segment::{
    Document, input, is_overlap,
    state::{Pin, Value},
};
mod plan;
mod prepared;
mod scan;
pub(super) use prepared::Prepared;
pub(super) use scan::{Scanning, Selection};

pub(super) struct Released {
    pub(super) bytes: usize,
    pub(super) chunks: segments::Count,
}

impl Released {
    pub(super) const fn new() -> Self {
        Self {
            bytes: 0,
            chunks: segments::Count::EMPTY,
        }
    }

    pub(super) fn record(&mut self, bytes: usize) {
        self.bytes += bytes;
        if bytes != 0 {
            self.chunks = segments::Count::new(self.chunks.into_raw() + 1);
        }
    }

    /// Reports disjoint owners from this decoder's admitted input table.
    pub(super) fn add(&self, bytes: usize, chunks: segments::Count) -> (usize, segments::Count) {
        (
            bytes + self.bytes,
            segments::Count::new(chunks.into_raw() + self.chunks.into_raw()),
        )
    }
}

pub(super) struct Stream {
    release: input::Position,
    field: usize,
    bytes: usize,
    chunks: segments::Count,
}
impl Stream {
    pub(in crate::segment) fn new() -> Self {
        Self {
            release: input::Position::START,
            field: 0,
            bytes: 0,
            chunks: segments::Count::EMPTY,
        }
    }
    fn advance(&mut self, next: input::Position) {
        self.release = next;
        self.field = 0;
    }
    fn restart(&mut self) {
        self.release = input::Position::START;
        self.field = 0;
    }
    /// Each field comparison or empty owner advances within the same budget.
    /// No parser or materializer mutates the fields while this walk is pending.
    /// Records the bytes and the one chunk released by a segment. Released
    /// bytes are a subset of the input length, which the input constructor
    /// proved fits `usize`, and chunks are a subset of its table.
    fn reap(
        &mut self,
        input: &mut input::Input<'_>,
        fields: &[Option<Value>],
        end: input::Position,
        pin: Pin,
        budget: &mut usize,
    ) -> Poll<()> {
        while self.release < end {
            if *budget == 0 {
                return Poll::Pending;
            }
            let Some(part) = input.entry(self.release) else {
                return Poll::Ready(());
            };
            let next = part.next;
            let Some(bytes) = NonZero::new(part.len()) else {
                *budget -= 1;
                self.advance(next);
                continue;
            };
            let range = &part.range;
            if let Pin::Range(ref pin) = pin
                && is_overlap(pin, range)
            {
                return Poll::Ready(());
            }
            let mut retained = false;
            while let Some(value) = fields.get(self.field) {
                if *budget == 0 {
                    return Poll::Pending;
                }
                *budget -= 1;
                self.field += 1;
                if value.as_ref().is_some_and(|value| value.is_retained(range)) {
                    retained = true;
                    break;
                }
            }
            if !retained {
                if *budget == 0 {
                    return Poll::Pending;
                }
                *budget -= 1;
                part.clear();
                self.bytes += bytes.get();
                self.chunks = segments::Count::new(self.chunks.into_raw() + 1);
            }
            self.advance(next);
        }
        Poll::Ready(())
    }
    pub(super) fn drain(&mut self) -> Released {
        Released {
            bytes: mem::take(&mut self.bytes),
            chunks: mem::replace(&mut self.chunks, segments::Count::EMPTY),
        }
    }
}
impl<'d> Scanning<'d> {
    pub(super) fn release(self) -> crate::segment::Release<'d> {
        Document::new(self.input, self.selection.values).release()
    }

    pub(super) fn step<E, W>(
        &mut self,
        budget: NonZero<usize>,
        boundary: ControlFlow<E, W>,
    ) -> crate::Result<Poll<(ControlFlow<E, W>, usize)>> {
        let mut left = budget.get();
        while left != 0 {
            let pin = self.state.pin(self.cursor.absolute);
            let end = self.cursor.segment;
            if self
                .stream
                .reap(&mut self.input, &self.selection.values, end, pin, &mut left)
                .is_pending()
            {
                break;
            }
            if self.state.is_done() {
                return Ok(Poll::Ready((boundary, left)));
            }
            if boundary.is_continue()
                && self.cursor.absolute == self.input.len()
                && self.state.can_wait()
            {
                return Ok(Poll::Ready((boundary, left)));
            }
            if left == 0 {
                break;
            }
            let skipped = self.skip(left);
            if skipped != 0 {
                left -= skipped;
            } else {
                self.transition(&mut left)?;
            }
        }
        Ok(Poll::Pending)
    }
}
