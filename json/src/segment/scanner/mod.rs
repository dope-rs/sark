use std::{mem, num::NonZero, task::Poll};

use o3::buffer::segments;

use crate::segment::{
    input, is_overlap,
    state::{Pin, Value},
};
mod plan;
mod prepared;
mod scan;
pub(super) use prepared::Prepared;
pub(super) use scan::Scanning;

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
    pub(super) fn append(&mut self, other: Self) {
        self.bytes += other.bytes;
        self.chunks = segments::Count::new(self.chunks.into_raw() + other.chunks.into_raw());
    }
}

pub(super) struct Stream {
    release: input::Position,
    field: usize,
    released: Released,
}
impl Stream {
    pub(in crate::segment) fn new() -> Self {
        Self {
            release: input::Position::START,
            field: 0,
            released: Released::new(),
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
    /// Charges each comparison and owner release to the same work budget.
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
            let Some(part) = self.release.entry(input) else {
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
                self.released.record(bytes.get());
            }
            self.advance(next);
        }
        Poll::Ready(())
    }
    pub(super) fn drain(&mut self) -> Released {
        mem::replace(&mut self.released, Released::new())
    }
}
