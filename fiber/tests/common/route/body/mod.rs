pub use chunks::{Chunks, Trace};
use sark_http::{field::text::IntError, payload::response::status};

#[sark_fiber::request]
pub struct DecimalRequest {
    #[query("a", default = "0")]
    a: u64,
    #[query("b", default = "0")]
    b: u64,
    #[ascii_u64_body]
    value: Result<u64, IntError>,
}

#[sark_fiber::response(json)]
pub struct DecimalReply {
    status: status::Code,
    body: u64,
}

#[sark_fiber::response(raw)]
pub struct DecimalError {
    status: status::Code,
    body: &'static [u8],
}

#[sark_fiber::handler]
pub fn decimal(request: DecimalRequest) -> Result<DecimalReply, DecimalError> {
    let value = request.value.map_err(|error| DecimalError {
        status: status::Code::BAD_REQUEST,
        body: match error {
            IntError::Empty => b"empty",
            IntError::InvalidByte => b"invalid",
            IntError::Overflow => b"overflow",
        },
    })?;
    let body = request.a.checked_add(request.b)
        .and_then(|sum| sum.checked_add(value))
        .ok_or(DecimalError { status: status::Code::BAD_REQUEST, body: b"sum" })?;
    Ok(DecimalReply { status: status::Code::OK, body })
}

#[sark_fiber::response(raw)]
pub struct OwnedReply {
    pub status: status::Code,
    pub body: Vec<u8>,
}

#[sark_fiber::handler]
pub fn ping() -> OwnedReply {
    OwnedReply {
        status: status::Code::OK,
        body: b"pong".to_vec(),
    }
}

mod chunks;
pub mod discard;
pub mod stream;

pub mod length;

pub mod retained;

pub mod tunnels;
