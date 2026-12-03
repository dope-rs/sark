use sark_http::payload::response::status;

use crate::common::route::body::OwnedReply;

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
pub(crate) fn body<#[body] B>(req: BodyReq) -> OwnedReply {
    OwnedReply {
        status: status::Code::OK,
        body: format!("body:{}", req.payload.len()).into_bytes(),
    }
}

#[sark_fiber::handler]
pub(crate) fn large() -> OwnedReply {
    OwnedReply {
        status: status::Code::OK,
        body: vec![b'x'; 32 * 1024],
    }
}

#[sark_fiber::handler]
pub(crate) fn large_static() -> StaticReply<'d> {
    StaticReply {
        status: status::Code::OK,
        body: &LARGE_STATIC_BODY,
    }
}

sark_fiber::define_route! {
    pub KeepAliveDispatch: () => {
        GET "/ping" => crate::common::route::body::ping,
        GET "/large" => large,
        GET "/large-static" => large_static,
        POST "/body" => body,
        GET "/encoding" => request(query) encoding::plain,
        GET "/encoding-gzip" => request(query) encoding::optional,
        HEAD "/encoding-gzip" => request(query) encoding::optional,
        GET "/encoding-required" => request(query) encoding::required,
    }
}

pub mod encoding;
pub mod events;
