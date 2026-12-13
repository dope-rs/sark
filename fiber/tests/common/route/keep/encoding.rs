use o3::mem::Rejected;
use std::cell::Cell;

use dope::manifold::network::listener::conn::write::HEADER_CAPACITY;
use o3::buffer::{
    resident::bound,
    write::{Sink, consume},
};
use sark_core::{
    http::{
        field::{self, Lower},
        payload::{
            Kind, fixed,
            response::{
                Encode, bounded, dispatch, encoded, exact, headers::Application, status::Code,
            },
        },
    },
    literal,
};

#[sark_fiber::request]
pub struct Request {
    #[query("shape", default = "0")]
    shape: u8,
    #[query("len", default = "512")]
    len: usize,
    #[query("status", default = "200")]
    status: u16,
    #[query("encoding", default = "0")]
    encoding: u8,
    #[query("calls", default = "0")]
    calls: usize,
    #[query("fields", default = "1")]
    fields: usize,
}

pub struct Reply<'req, 'd>(Request<'d, &'req [u8]>);

#[sark_fiber::handler]
pub(crate) fn plain(request: Request) -> Reply<'req, 'd> {
    Reply(request)
}

#[sark_fiber::handler]
pub(crate) fn optional(request: Request) -> Reply<'req, 'd> {
    Reply(request)
}

#[sark_fiber::handler]
#[gzip(required)]
pub(crate) fn required(request: Request) -> Reply<'req, 'd> {
    Reply(request)
}

struct Fields<'a> {
    calls: &'a Cell<usize>,
    encoding: u8,
}

const PADDING: usize =
    HEADER_CAPACITY + 1 - b"HTTP/1.1 200 OK\r\nx-padding: \r\nContent-Length: ".len();

impl field::Source<Application> for Fields<'_> {
    fn emit<'field, Out: field::Sink<'field, Application>>(
        &'field self,
        sink: Out,
    ) -> Result<Out, Out::Error> {
        let call = self.calls.replace(self.calls.get() + 1);
        let (name, value) = match (self.encoding, call) {
            (1, _) | (2, 0) => (
                literal!(Lower::try_header(b"content-encoding")),
                literal!(field::Value::try_bytes(b"identity")),
            ),
            (2, _) => (
                literal!(Lower::try_header(b"x-content-length")),
                literal!(field::Value::try_bytes(b"identity")),
            ),
            (3, _) => (
                literal!(Lower::try_header(b"cache-control")),
                literal!(field::Value::try_bytes(b"public, max-age=60")),
            ),
            (4, _) => (
                literal!(Lower::try_header(b"x-padding")),
                literal!(field::Value::try_bytes(&[b'x'; PADDING])),
            ),
            _ => (
                literal!(Lower::try_header(b"x-drift")),
                if call == 0 {
                    literal!(field::Value::try_bytes(b"measure"))
                } else {
                    literal!(field::Value::try_bytes(b"emitted"))
                },
            ),
        };
        sink.entry(field::Entry::new(name, value))
    }
}

struct Counted<'a> {
    bytes: &'a [u8],
    calls: &'a Cell<usize>,
}

impl Encode for Counted<'_> {
    fn encode<W: Sink<Error = consume::Error>>(self, out: &mut W) -> Result<(), consume::Error> {
        self.calls.set(self.calls.get() + 1);
        out.write_slice(self.bytes)
    }
}

impl exact::Body for Counted<'_> {
    fn encoded_len(&self) -> usize {
        self.bytes.len()
    }
}

impl bounded::Body for Counted<'_> {
    fn prepare(self) -> impl encoded::Prepared {
        (self.bytes.len().saturating_mul(2).max(1), self)
    }
}

struct Overflow<'a>(&'a Cell<usize>, usize);

impl Encode for Overflow<'_> {
    fn encode<W: Sink<Error = consume::Error>>(self, out: &mut W) -> Result<(), consume::Error> {
        self.0.set(self.0.get() + 1);
        out.write_slice(b"unexpected")
    }
}

impl exact::TryBody for Overflow<'_> {
    fn try_prepare(self) -> Result<impl encoded::Prepared, Rejected<Self, exact::Overflow>> {
        self.0.set(self.0.get() + 1);
        match exact::Overflow::try_add(usize::MAX, self.1) {
            Ok(len) => Ok((len, self)),
            Err(error) => Err(Rejected::new(self, error)),
        }
    }
}

impl bounded::Body for Overflow<'_> {
    fn prepare(self) -> impl encoded::Prepared {
        self.0.set(self.0.get() + 1);
        (usize::MAX, self)
    }
}

impl<'req, 'd, D, Ranges: Copy + 'd> dispatch::Emit<'req, 'd, D, Ranges> for Reply<'req, 'd> {
    type Kind = dispatch::Sync;
    type Stream = dispatch::Never;
    type Bound = bound::Unbounded;
    const BODY: Kind = Kind::Inline;

    fn consume<W: dispatch::Transaction<'req, 'd, Self::Stream, Ranges>>(
        self,
        writer: W,
    ) -> W::Done {
        let request = self.0;
        let status = match request.status {
            103 => Code::EARLY_HINTS,
            204 => Code::NO_CONTENT,
            205 => Code::RESET_CONTENT,
            304 => Code::NOT_MODIFIED,
            _ => Code::OK,
        };
        let emitted = Cell::new(0);
        let calls = Cell::new(0);
        let fields = Fields {
            calls: &emitted,
            encoding: request.encoding,
        };
        let bytes = vec![b'x'; request.len];
        let done = match request.shape {
            0 => writer.fixed::<Code, _, _>(status, fields, bytes),
            1 => writer.statics::<Code, _>(status, fields, fixed::Body::new(&[b'x'; 512])),
            2 => writer.encoded::<true, Code>(
                status,
                fields,
                Counted {
                    bytes: &bytes,
                    calls: &calls,
                },
            ),
            3 => writer.encoded::<false, Code>(
                status,
                fields,
                Counted {
                    bytes: &bytes,
                    calls: &calls,
                },
            ),
            4 => writer.encoded::<true, Code>(status, fields, Overflow(&calls, request.len)),
            5 => writer.encoded::<false, Code>(status, fields, Overflow(&calls, request.len)),
            6 => writer.fixed::<Code, _, _>(status, fields, bytes.as_slice()),
            _ => return writer.fixed::<Code, _, _>(Code::BAD_REQUEST, (), fixed::Body::new(&[])),
        };
        assert_eq!(calls.get(), request.calls, "body encoding and size calls");
        assert_eq!(emitted.get(), request.fields, "actual field emissions");
        done
    }
}
