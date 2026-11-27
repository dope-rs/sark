use sark_http::payload::response::status;

pub(crate) static OK_BODY: [u8; 2] = *b"ok";

#[sark_fiber::static_response(status::Code::OK, &OK_BODY)]
#[header("content-type", "text/plain")]
pub struct Full;
