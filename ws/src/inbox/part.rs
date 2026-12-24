use crate::{frame, role};
use dope_manifold::{conn, io};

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
    pub(super) fn new<R: role::Role>(front: &frame::Front<R>, head: &[u8], most: usize) -> Self {
        let mut part = Self {
            kind: front.kind,
            heap: frame::Heap::default(),
            mask: front.mask(head),
            left: 0,
            is_last: false,
        };
        part.more(front, head, most);
        part
    }

    /// the whole of it is at most `most` bytes long
    pub(super) fn more<R: role::Role>(
        &mut self,
        front: &frame::Front<R>,
        head: &[u8],
        most: usize,
    ) {
        self.mask = front.mask(head);
        self.left = front.size as usize;
        self.is_last = front.is_last;
        self.heap.until(if self.is_last {
            self.heap.size() + self.left
        } else {
            most
        });
    }

    pub(super) fn size(&self) -> usize {
        self.heap.size()
    }

    pub(super) fn fill(&mut self, input: &mut io::Input<'_>, seen: &io::Seen<'_, '_>) {
        let count = self.left.min(input.bytes().len());
        let bytes = input.take(count).unwrap_or_default();
        self.heap.push((seen, input), bytes, &mut self.mask);
        self.left -= count;
    }

    /// the message, and what is owed for it
    pub(super) fn whole<'l>(
        &mut self,
    ) -> Result<(crate::Message<'l>, Option<conn::Loan>), crate::Close> {
        use std::mem::take;
        let heap = take(&mut self.heap);
        Ok(if self.kind == frame::Kind::Text {
            let (text, loan) = heap.text()?;
            (crate::Message::Text(text.into()), loan)
        } else {
            let (bytes, loan) = heap.bytes();
            (crate::Message::Binary(bytes.into()), loan)
        })
    }
}
