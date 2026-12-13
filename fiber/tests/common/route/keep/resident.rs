use dope_fiber::task::{Stream, context::PollCall};
use o3::buffer::resident::bound;
use sark_core::http::payload::{
    Kind,
    response::{
        dispatch::{Emit, Polled, Source, Transaction, chunk::Chunk},
        status::Code,
    },
};
use std::{cell::Cell, task::Poll};

thread_local! {
    static CONVERSIONS: Cell<usize> = const { Cell::new(0) };
    static LENGTHS: Cell<usize> = const { Cell::new(0) };
    static DROPS: Cell<usize> = const { Cell::new(0) };
}

const BYTES: &[u8; 4] = b"body";

pub(crate) struct Fallback<'d>(Option<Chunk<'d>>);

impl<'d> From<Chunk<'d>> for Fallback<'d> {
    fn from(body: Chunk<'d>) -> Self {
        CONVERSIONS.set(CONVERSIONS.get() + 1);
        Self(Some(body))
    }
}

impl Source for Fallback<'_> {
    fn length(&self) -> u64 {
        LENGTHS.set(LENGTHS.get() + 1);
        BYTES.len() as u64
    }
}

impl<'d> Stream<'d> for Fallback<'d> {
    type Item = Chunk<'d>;

    fn poll_next(call: PollCall<'_, '_, 'd, Self>) -> Poll<Option<Self::Item>> {
        Poll::Ready(call.into_parts().0.get_mut().0.take())
    }
}

impl Drop for Fallback<'_> {
    fn drop(&mut self) {
        assert!(self.0.is_some(), "fallback was polled");
        DROPS.set(DROPS.get() + 1);
    }
}

#[sark_fiber::request]
pub(crate) struct Request {
    #[query("status", default = "200")]
    status: u16,
}

pub(crate) struct Reply(u16);

#[sark_fiber::handler]
pub(crate) fn reply(request: Request) -> Reply {
    Reply(request.status)
}

impl<'req, 'd, D, R: Copy + 'd> Emit<'req, 'd, D, R> for Reply {
    type Kind = Polled<true>;
    type Stream = Fallback<'d>;
    type Bound = bound::AtMost<0>;

    const BODY: Kind = Kind::Stream;

    fn consume<W: Transaction<'req, 'd, Self::Stream, R, Self::Kind>>(self, writer: W) -> W::Done {
        let (status, expected) = match self.0 {
            103 => (Code::EARLY_HINTS, (1, 0, 1)),
            304 => (Code::NOT_MODIFIED, (1, 1, 1)),
            200 => (Code::OK, (0, 0, 0)),
            _ => (Code::BAD_REQUEST, (0, 0, 0)),
        };
        let done = writer.resident::<Code>(status, (), Chunk::from(BYTES));
        assert_eq!((CONVERSIONS.take(), LENGTHS.take(), DROPS.take()), expected);
        done
    }
}
