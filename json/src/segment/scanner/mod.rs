use std::{mem, num::NonZero, task::Poll};

use o3::buffer::segments;

use crate::segment::{
    Entry, input, is_overlap,
    state::{Pin, Value},
};
mod plan;
mod prepared;
mod scan;
pub(super) use plan::Plan;
pub(super) use prepared::Prepared;
pub(super) use scan::{Object, Scanning};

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
    fn restart(&mut self) {
        self.release = input::Position::START;
        self.field = 0;
    }
    /// Each unit advances one owner or one retained field in original input order.
    fn reap(
        &mut self,
        input: &mut input::Input<'_>,
        fields: &[Entry],
        retained: usize,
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
                self.release = next;
                continue;
            };
            let range = &part.range;
            if let Pin::Range(ref pin) = pin
                && is_overlap(pin, range)
            {
                return Poll::Ready(());
            }
            *budget -= 1;
            if let Some(entry) = fields[..retained].get(self.field) {
                let original = fields[entry.retained]
                    .value
                    .as_ref()
                    .and_then(Value::original);
                match original {
                    Some(original) if original.end > range.start => {
                        if original.start < range.end {
                            self.release = next;
                            continue;
                        }
                    }
                    _ => {
                        self.field += 1;
                        continue;
                    }
                }
            }
            part.clear();
            self.released.record(bytes.get());
            self.release = next;
        }
        Poll::Ready(())
    }
    pub(super) fn drain(&mut self) -> Released {
        mem::replace(&mut self.released, Released::new())
    }
}
