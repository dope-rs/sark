use std::task;

use dope::core::executor::task::{Stream, context::PollCall};
use sark_http::payload::response::dispatch::{self, chunk};

/// A stream that yields iterator chunks without allocation.
#[repr(transparent)]
pub struct IterStream<I> {
    iter: I,
}

impl<'d, I> Stream<'d> for IterStream<I>
where
    I: Iterator + Unpin,
{
    type Item = I::Item;

    fn poll_next(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Option<Self::Item>> {
        task::Poll::Ready(call.into_fiber().get_mut().iter.next())
    }
}

pub trait IntoStream<'a>: IntoIterator<Item = chunk::Chunk<'a>> + Sized
where
    Self::IntoIter: Unpin,
{
    fn into_stream(self) -> dispatch::Stream<IterStream<Self::IntoIter>> {
        dispatch::Stream::new(Some(IterStream {
            iter: self.into_iter(),
        }))
    }
}

impl<'a, I> IntoStream<'a> for I
where
    I: IntoIterator<Item = chunk::Chunk<'a>>,
    I::IntoIter: Unpin,
{
}
