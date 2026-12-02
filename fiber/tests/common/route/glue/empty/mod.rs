use std::cell::Cell;

use o3::buffer::segments;
use sark_core::body::{self, admit};
use sark_fiber::request::BodyLen;
use sark_http::{
    field::head::AcceptEncoding,
    payload::{fixed, response::status::Code},
};

mod drop;

pub const HEAD: &[u8] = b"GET / HTTP/1.1\r\nHost: empty\r\nX-Proof: kept\r\n\r\n";
pub const BODY: &[u8] =
    b"POST /inspect HTTP/1.1\r\nHost: empty\r\nX-Proof: kept\r\nContent-Length: 1\r\n\r\nx";
pub const CHUNKED: &[u8] =
    b"POST /inspect HTTP/1.1\r\nHost: empty\r\nX-Proof: kept\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n\r\n";
pub const ENCODING_BODY: &[u8] =
    b"POST /inspect HTTP/1.1\r\nHost: empty\r\nX-Proof: kept\r\nAccept-Encoding: br\r\nAccept-Encoding: gzip\r\nContent-Length: 1\r\n\r\nx";

thread_local! {
    pub static DROPS: Cell<usize> = const { Cell::new(0) };
}

#[sark_fiber::request]
pub struct Request {}

#[sark_fiber::request]
pub struct Tracked {}

#[sark_fiber::request]
pub struct Inspected {
    #[body_len]
    pub len: BodyLen,
    #[header("x-proof")]
    pub proof: Option<Shared>,
    #[header("accept-encoding")]
    pub encoding: Option<AcceptEncoding>,
}

#[sark_fiber::response(raw)]
pub struct Reply<'d> {
    pub status: Code,
    body: fixed::Body<'d>,
}

#[sark_fiber::handler]
pub async fn inspect(request: Inspected) -> Reply<'d> {
    let proof = request.proof.as_ref().map(|value| value.as_slice());
    let body: &[u8] = match (proof, request.len.len(), request.encoding) {
        (Some(b"kept"), 0, None) => b"empty",
        (Some(b"kept"), 1, None) => b"body",
        (Some(b"kept"), 1, Some(encoding))
            if Ok(encoding)
                == AcceptEncoding::try_parse(crate::common::h1::fields::ENCODING_VALUE) =>
        {
            b"encoded"
        }
        _ => b"invalid",
    };
    Reply {
        status: Code::OK,
        body: fixed::Body::new(body),
    }
}

#[sark_fiber::handler]
pub async fn plain(_: Request, calls: &Cell<usize>) -> Reply<'d> {
    calls.set(calls.get() + 1);
    Reply {
        status: Code::OK,
        body: fixed::Body::new(b"ok"),
    }
}

#[sark_fiber::handler]
pub async fn tracked(request: Tracked, calls: &Cell<usize>) -> Reply<'d> {
    calls.set(calls.get() + 1);
    drop(request);
    Reply {
        status: Code::OK,
        body: fixed::Body::new(b"ok"),
    }
}

#[sark_fiber::handler]
pub async fn built(
    request: crate::common::route::chunked::apps::JsonReq,
    calls: &Cell<usize>,
) -> Reply<'d> {
    calls.set(calls.get() + 1);
    Reply {
        status: if request.body.value.as_slice() == b"ok" {
            Code::OK
        } else {
            Code::BAD_REQUEST
        },
        body: fixed::Body::new(b"ok"),
    }
}

#[sark_fiber::handler(impl tracked)]
async fn tracked_tuple(request: Tracked, calls: &(Cell<usize>,)) -> Reply<'d> {
    calls.0.set(calls.0.get() + 1);
    drop(request);
    Reply {
        status: Code::OK,
        body: fixed::Body::new(b"ok"),
    }
}

#[sark_fiber::handler(impl built)]
async fn built_tuple(
    request: crate::common::route::chunked::apps::JsonReq,
    calls: &(Cell<usize>,),
) -> Reply<'d> {
    calls.0.set(calls.0.get() + 1);
    Reply {
        status: if request.body.value.as_slice() == b"ok" {
            Code::OK
        } else {
            Code::BAD_REQUEST
        },
        body: fixed::Body::new(b"ok"),
    }
}

pub fn body<'d, C: body::Codec<'d>>(
    max: usize,
    len: usize,
    source: Option<segments::raw::Data<'d>>,
) -> body::Body<'d, C::Buffer, (), (), admit::Buffered, <C::Buffer as body::Buffer<'d>>::Parts> {
    admit::Plan::new(
        <C::Buffer as body::Buffer<'d>>::INTAKE.retention(),
        max,
        admit::Length::Known(len),
    )
    .try_admit(max, len)
    .and_then(|proof| match source {
        Some(source) => {
            body::try_new::<C::Buffer, _, _, _>(proof, source).map_err(|error| error.into_parts().1)
        }
        None => body::try_empty::<C::Buffer, _, _, _>(proof, Default::default())
            .map_err(|error| error.into_parts().1),
    })
    .expect("admitted body")
}
