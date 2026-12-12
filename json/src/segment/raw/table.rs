use std::{ops::DerefMut, task::Poll};

use crate::segment::{Capture, Entry, Fields, Layout, ValueKind};
use o3::depot::array;

pub trait Table: DerefMut<Target = [Entry]> {
    fn slots() -> Self;
    fn retire(&mut self, budget: &mut usize) -> Poll<()>;
}

impl<const N: usize> Table for Fields<N> {
    fn slots() -> Self {
        let mut entries = array::Vec::new();
        while let Some(slot) = entries.vacancy() {
            slot.insert(Entry {
                value: None,
                retained: 0,
            });
        }
        Self(entries)
    }

    fn retire(&mut self, budget: &mut usize) -> Poll<()> {
        while *budget != 0 && self.0.pop().is_some() {
            *budget -= 1;
        }
        if self.is_empty() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

pub(in crate::segment) struct Selection<F: Layout> {
    pub(in crate::segment) retained: usize,
    pub(in crate::segment) next: usize,
    pub(in crate::segment) values: F,
    pub(in crate::segment) comma: bool,
}

impl<F: Layout> Selection<F> {
    pub(in crate::segment) fn new(values: F) -> Self {
        Self {
            retained: 0,
            next: 0,
            values,
            comma: false,
        }
    }

    pub(in crate::segment) fn finish(&mut self, capture: Capture, end: usize, kind: ValueKind) {
        if let Some((field, value)) = capture.finish(end, kind) {
            if value.original().is_some() {
                // SAFETY: every retained field occupies a distinct selected slot.
                unsafe { self.values.get_unchecked_mut(self.retained) }.retained = field;
                self.retained += 1;
            }
            // SAFETY: selection supplied this index from the schema of this table.
            unsafe { self.values.get_unchecked_mut(field) }.value = Some(value);
        }
        self.comma = true;
    }
}
