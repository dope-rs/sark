use std::cell::Cell;

use crate::common::Yield;
use o3::buffer::write::{Sink, consume};
use sark_core::http::payload::response::{Encode, Encoded, Output, exact, status::Code};

use crate::common::support::Fixed;

pub const CASES: [(&[u8], &[u8], usize); 2] = [
    (
        b"GET /failed HTTP/1.1\r\nHost: terminal\r\n\r\nGET /next HTTP/1.1\r\nHost: terminal\r\nConnection: close\r\n\r\n",
        b"HTTP/1.1 500 ",
        1,
    ),
    (
        b"GET /success HTTP/1.1\r\nHost: terminal\r\n\r\nGET /next HTTP/1.1\r\nHost: terminal\r\nConnection: close\r\n\r\n",
        b"HTTP/1.1 200 ",
        2,
    ),
];

pub struct __W<'a>(pub &'a Cell<usize>);

pub struct Incomplete;

impl exact::Body for Incomplete {
    fn encoded_len(&self) -> usize {
        2
    }
}

impl Encode for Incomplete {
    fn encode<W: Sink<Error = consume::Error>>(self, out: &mut W) -> Result<(), consume::Error> {
        out.write_slice(b"x")
    }
}

#[sark_fiber::handler]
pub(crate) async fn failed() -> Output<(), Incomplete, Encoded<true>> {
    Yield::new().await;
    Output::new(Code::OK, (), Incomplete)
}

#[sark_fiber::handler]
pub(crate) async fn success() -> Fixed<'d> {
    Yield::new().await;
    Fixed::ok(b"ok")
}

#[sark_fiber::handler]
pub(crate) fn next(state: &__W<'_>) -> Fixed<'d> {
    state.0.set(state.0.get() + 1);
    Fixed::ok(b"next")
}

sark_fiber::define_route! {
    pub(crate) App<'e>: __W<'e> => {
        GET "/failed" => async(capacity = 1, body = discarded) failed,
        GET "/success" => async(capacity = 1, body = discarded) success,
        GET "/next" => next,
    }
}
