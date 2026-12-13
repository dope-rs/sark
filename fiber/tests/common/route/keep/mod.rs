use o3::buffer::write::{Init, consume};
use sark_core::http::payload::response::{Encode, exact, status};

use crate::common::support::Reply;

pub static LARGE_STATIC_BODY: [u8; 32 * 1024] = [b's'; 32 * 1024];

#[sark_fiber::request]
pub struct BodyReq {
    #[raw_body]
    pub payload: Segments,
}

#[sark_fiber::response(raw)]
#[header_static("content-encoding", "identity")]
pub struct StaticReply<'d> {
    pub status: status::Code,
    pub body: &'d [u8],
}

#[sark_fiber::handler]
pub(crate) fn body<#[body] B>(req: BodyReq) -> Reply {
    Reply::ok(format!("body:{}", req.payload.len()).into_bytes())
}

#[sark_fiber::handler]
pub(crate) fn large() -> Reply {
    Reply::ok(vec![b'x'; 32 * 1024])
}

#[sark_fiber::handler]
pub(crate) fn large_static() -> StaticReply<'d> {
    StaticReply {
        status: status::Code::OK,
        body: &LARGE_STATIC_BODY,
    }
}

pub struct Bytes;

impl Encode for Bytes {
    const MAX_LEN: usize = LARGE_STATIC_BODY.len();

    fn encode<W: Init<Error = consume::Error>>(self, out: &mut W) -> Result<(), consume::Error> {
        out.write_slice(&LARGE_STATIC_BODY)
    }
}

impl exact::Body for Bytes {
    fn encoded_len(&self) -> usize {
        Self::MAX_LEN
    }
}

#[sark_fiber::response(exact)]
#[status(status::Code::OK)]
pub struct ExactReply {
    body: Bytes,
}

#[sark_fiber::handler]
pub(crate) fn large_exact() -> ExactReply {
    ExactReply { body: Bytes }
}

sark_fiber::define_route! {
    pub KeepAliveDispatch: () => {
        GET "/ping" => crate::common::route::body::ping,
        GET "/large" => large,
        GET "/large-static" => large_static,
        GET "/large-exact" => large_exact,
        POST "/body" => body,
        GET "/encoding" => request(query) encoding::plain,
        GET "/encoding-gzip" => request(query) encoding::optional,
        HEAD "/encoding-gzip" => request(query) encoding::optional,
        GET "/encoding-required" => request(query) encoding::required,
    }
}

pub mod encoding;
pub mod events;
pub mod resident;
