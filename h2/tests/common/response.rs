use std::cell::Cell;

use dope::core::driver::settings;
use dope_test::alloc::Tracker;
use o3::buffer::{resident::bound, storage, write::{Sink, consume}};
use sark_h2::server::{self, service::{Handler, Request}};
use sark_http::{
    field,
    payload::{self, response::{Encode, Fixed, bounded, dispatch, exact, status::Code}},
};

use crate::common::headers::{entry, TEXT};

pub const HEAD: [field::Entry<'static>; 4] = [
    field::literal!(entry(b":method", b"HEAD")),
    field::literal!(entry(b":scheme", b"http")),
    field::literal!(entry(b":path", b"/")),
    field::literal!(entry(b":authority", b"localhost")),
];

pub const CONNECT: [field::Entry<'static>; 2] = [
    field::literal!(entry(b":method", b"CONNECT")),
    field::literal!(entry(b":authority", b"localhost:443")),
];

pub struct Body<'a> {
    pub bytes: &'a [u8],
    pub len: usize,
    pub encoded: &'a Cell<usize>,
    pub dropped: &'a Cell<usize>,
}

impl Encode for Body<'_> {
    fn encode<W>(self, out: &mut W) -> Result<(), consume::Error>
    where
        W: Sink<Error = consume::Error>,
    {
        self.encoded.set(self.encoded.get() + 1);
        out.write_slice(self.bytes)
    }
}

impl exact::Body for Body<'_> {
    fn encoded_len(&self) -> usize {
        self.len
    }
}

impl bounded::Body for Body<'_> {
    fn max_len(&self) -> usize {
        self.len
    }
}

impl Drop for Body<'_> {
    fn drop(&mut self) {
        self.dropped.set(self.dropped.get() + 1);
    }
}

#[derive(Clone, Copy)]
pub enum Kind {
    Fixed,
    Sized,
    EmptyStream,
    Exact,
    Bounded,
}

pub struct Reply<'a> {
    pub status: &'a Cell<Code>,
    pub kind: Kind,
    pub bytes: &'a [u8],
    pub len: usize,
    pub calls: &'a Cell<usize>,
    pub encoded: &'a Cell<usize>,
    pub dropped: &'a Cell<usize>,
    pub allocations: &'a Cell<usize>,
}

impl Handler for Reply<'_> {
    type Egress<'d> = bound::Unbounded;
    type Output<'req, 'd> = &'req Self
    where Self: 'req, 'd: 'req;

    fn handle<'req, 'd>(&'req self, _: Request<'req, 'd>) -> Self::Output<'req, 'd>
    where 'd: 'req,
    {
        self.calls.set(self.calls.get() + 1);
        self
    }
}

impl<'req, 'd, D> dispatch::Response<'req, 'd, D> for &'req Reply<'_> {
    type Kind = dispatch::Sync;
    type Stream = dispatch::Never;
    type Bound = bound::Unbounded;
    const BODY: payload::Kind = payload::Kind::Inline;

    fn consume<W: dispatch::Transaction<'req, 'd, Stream = dispatch::Never>>(
        self, writer: W,
    ) -> W::Done {
        let status = self.status.get();
        match self.kind {
            Kind::Fixed => writer.fixed(status, [TEXT], self.bytes.to_vec()),
            Kind::Sized => writer.sized_static(status, [TEXT], b"response"),
            Kind::EmptyStream => writer.stream(status, [TEXT], None),
            Kind::Exact | Kind::Bounded => {
                let body = Body {
                    bytes: self.bytes,
                    len: self.len,
                    encoded: self.encoded,
                    dropped: self.dropped,
                };
                let measure = Tracker::begin();
                let done = match self.kind {
                    Kind::Exact => writer.encoded::<true>(status, (), body),
                    _ => writer.encoded::<false>(status, (), body),
                };
                self.allocations.set(measure.finish().allocations);
                done
            }
        }
    }
}

pub fn plan() -> server::Plan {
    server::Plan::new(
        server::Config {
            max_request_body_bytes: 4096,
            max_request_body_chunks: 16,
            max_connection_body_bytes: 4096,
            max_connection_body_chunks: 16,
            max_outbound_bytes: 64 << 10,
        },
        settings::Receive::fixed::<2, 4096>(),
    ).expect("response plan")
}

pub struct Once<'a> {
    pub body: Cell<Option<storage::Shared>>,
    pub calls: &'a Cell<usize>,
}

impl Handler for Once<'_> {
    type Egress<'d> = bound::Unbounded;
    type Output<'req, 'd> = Fixed<(), storage::Shared>
    where Self: 'req, 'd: 'req;

    fn handle<'req, 'd>(&'req self, _: Request<'req, 'd>) -> Self::Output<'req, 'd>
    where 'd: 'req,
    {
        self.calls.set(self.calls.get() + 1);
        let body = match self.body.take() {
            Some(body) => body,
            None => storage::Shared::default(),
        };
        Fixed::new(Code::OK, (), body)
    }
}

