use std::{array, task};

use dope_fiber::task::{Stream, context::PollCall};
use sark_core::http::payload::response::dispatch::{self, chunk};

/// A stream that yields iterator chunks without allocation.
#[repr(transparent)]
pub struct IterStream<I> {
    iter: I,
}

impl<'d, const N: usize> Stream<'d> for IterStream<array::IntoIter<chunk::Chunk<'d>, N>> {
    type Item = chunk::Chunk<'d>;

    fn is_final(&self) -> bool {
        self.iter.as_slice().is_empty()
    }

    fn poll_next(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Option<Self::Item>> {
        task::Poll::Ready(call.into_fiber().get_mut().iter.next())
    }
}

pub trait IntoStream<'a>: IntoIterator<Item = chunk::Chunk<'a>> {
    fn into_stream(self) -> dispatch::Stream<IterStream<Self::IntoIter>>;
}

impl<'a, const N: usize> IntoStream<'a> for [chunk::Chunk<'a>; N] {
    fn into_stream(self) -> dispatch::Stream<IterStream<Self::IntoIter>> {
        dispatch::Stream::new(Some(IterStream {
            iter: self.into_iter(),
        }))
    }
}
