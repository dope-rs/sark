use sark_http::payload::response::status;

pub(crate) static OK: [u8; 2] = *b"ok";

#[sark_fiber::static_response(status::Code::OK, &OK)]
#[header("content-type", "text/plain")]
pub struct Full;

#[sark_fiber::response(raw)]
pub struct OwnedReply {
    pub status: status::Code,
    pub body: Vec<u8>,
}

#[sark_fiber::handler]
pub(crate) fn ping() -> OwnedReply {
    OwnedReply {
        status: status::Code::OK,
        body: b"pong".to_vec(),
    }
}

pub mod decimal;
pub mod discard;
pub mod stream;

pub mod length;

pub mod retained;

pub mod tunnels;
