use std::{array::IntoIter, cell::Cell, pin::Pin, rc::Rc, task::Poll};

use dope_fiber::task::{Stream, context::PollCall};
use sark_core::http::payload::response::dispatch::{self, Source, chunk::Chunk};

pub struct Counted<'d> {
    length: u64,
    chunks: IntoIter<Option<&'d [u8; 2]>, 3>,
}

impl Counted<'_> {
    const HEAD_ONLY: u64 = u64::MAX;

    pub(crate) fn reply(n: u64) -> dispatch::Stream<Self, (), true> {
        dispatch::Stream::new((n != 0).then(|| Self {
            length: n,
            chunks: [Some(b"ab"), None, Some(b"cd")].into_iter(),
        }))
    }
}

impl Source for Counted<'_> {
    fn length(&self) -> u64 {
        self.length
    }
}

impl<'d> Stream<'d> for Counted<'d> {
    type Item = Chunk<'d>;

    fn poll_next(call: PollCall<'_, '_, 'd, Self>) -> Poll<Option<Self::Item>> {
        let (source, cx) = call.into_parts();
        let source = source.get_mut();
        assert_ne!(source.length, Self::HEAD_ONLY, "HEAD source polled");
        match source.chunks.next() {
            Some(None) => {
                cx.wake();
                Poll::Pending
            }
            item => Poll::Ready(item.flatten().map(Chunk::from)),
        }
    }
}

#[derive(Default)]
pub struct Trace {
    pub calls: Cell<usize>,
    pub heads: Cell<usize>,
    pub polls: Cell<usize>,
    pub drops: Cell<usize>,
    pub moved: Cell<bool>,
    pub resident: Cell<usize>,
}

#[pin_project::pin_project(PinnedDrop, !Unpin)]
pub struct Chunks<T> {
    chunks: IntoIter<Option<T>, 3>,
    pend_next: bool,
    trace: Option<Rc<Trace>>,
    address: Option<usize>,
    park: bool,
    final_item: bool,
}

impl<T> Chunks<T> {
    pub(crate) fn new<I: IntoIterator<Item = T>>(parts: I, trace: Option<Rc<Trace>>) -> Self {
        let mut chunks = [const { None }; 3];
        for (slot, item) in parts.into_iter().enumerate() {
            chunks[slot] = Some(item);
        }
        Self {
            chunks: chunks.into_iter(),
            pend_next: true,
            trace,
            address: None,
            park: false,
            final_item: false,
        }
    }

    fn is_drained(&self) -> bool {
        !matches!(self.chunks.as_slice(), [Some(_), ..])
    }

    pub(crate) fn park(mut self, park: bool) -> Self {
        self.park = park;
        self
    }

    pub(crate) fn end_on_last(mut self, known: bool) -> Self {
        self.final_item = known;
        self
    }
}

#[pin_project::pinned_drop]
impl<T> PinnedDrop for Chunks<T> {
    fn drop(self: Pin<&mut Self>) {
        if let Some(trace) = &self.project().trace {
            trace.drops.set(trace.drops.get() + 1);
        }
    }
}

impl<'d, T> Stream<'d> for Chunks<T> {
    type Item = T;

    fn is_final(&self) -> bool {
        self.final_item && !self.park && self.is_drained()
    }

    fn poll_next(call: PollCall<'_, '_, 'd, Self>) -> Poll<Option<Self::Item>> {
        let (self_, cx) = call.into_parts();
        let address = self_.as_ref().get_ref() as *const Self as usize;
        let drained = self_.is_drained();
        let this = self_.project();
        if let Some(trace) = &this.trace {
            trace.polls.set(trace.polls.get() + 1);
            if this
                .address
                .replace(address)
                .is_some_and(|old| old != address)
            {
                trace.moved.set(true);
            }
        }
        if drained {
            return if *this.park {
                Poll::Pending
            } else {
                Poll::Ready(None)
            };
        }
        if *this.pend_next {
            *this.pend_next = false;
            cx.wake();
            return Poll::Pending;
        }
        *this.pend_next = true;
        Poll::Ready(this.chunks.next().flatten())
    }
}
