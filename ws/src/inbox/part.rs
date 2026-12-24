use crate::{frame, role};
use dope_manifold::io;

/// a message that comes in parts, or is longer than the window: it lies in a place of its own
pub(super) struct Part {
    kind: frame::Kind,
    heap: frame::Heap,
    mask: frame::Mask,
    pub(super) left: usize,
    pub(super) is_last: bool,
}

impl Part {
    /// `head` are the bytes of `front`, whose body follows
    pub(super) fn new<R: role::Role>(front: &frame::Front<R>, head: &[u8]) -> Self {
        Self {
            kind: front.kind,
            heap: frame::Heap::default(),
            mask: front.mask(head),
            left: front.size as usize,
            is_last: front.is_last,
        }
    }

    pub(super) fn more<R: role::Role>(&mut self, front: &frame::Front<R>, head: &[u8]) {
        self.mask = front.mask(head);
        self.left = front.size as usize;
        self.is_last = front.is_last;
    }

    pub(super) const fn size(&self) -> usize {
        self.heap.size()
    }

    pub(super) fn fill(&mut self, input: &mut io::Input<'_>, most: usize) {
        let count = self.left.min(input.bytes().len());
        let end = if self.is_last {
            self.heap.size() + self.left
        } else {
            most
        };
        let bytes = input.take(count).unwrap_or_default();
        self.heap.push(bytes, &mut self.mask, end);
        self.left -= count;
    }

    pub(super) fn whole<'l>(&mut self) -> Result<crate::Message<'l>, crate::Close> {
        use std::mem::take;
        let heap = take(&mut self.heap);
        Ok(if self.kind == frame::Kind::Text {
            crate::Message::Text(heap.text()?.into())
        } else {
            crate::Message::Binary(heap.bytes().into())
        })
    }
}
