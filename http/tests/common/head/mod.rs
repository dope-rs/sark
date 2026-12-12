pub mod budget;
pub mod method;
pub mod trace;

use sark_http::{
    h1::head::line,
    method::Known,
    request::query::{Entries, Uri},
};

pub const ESCAPED_REQUEST_LINE: &[u8] =
    b"OPTIONS /a/target/longer/than/eight%2f?q=%41 HTTP/1.0\r\n";
pub const ESCAPED_PATH: &[u8] = b"/a/target/longer/than/eight%2f";
pub const CONNECT_ORIGIN: &[u8] = b"CONNECT / HTTP/1.1\r\n";
pub const INVALID_ESCAPE_PREFIX: &[u8] = b"GET /%z";
pub const RESPONSE_PREFIX: &[u8] = b"HTTP/1.1 200 OK\r\nX-Proof: a";
pub const RESPONSE_SUFFIX: &[u8] = b"b\r\n\r\n";
pub const CONNECT_RESPONSES: &[&[u8]] = &[
    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nraw",
    b"HTTP/1.1 204 No Content\r\nContent-Length: x\r\nContent-Length: 7\r\nTransfer-Encoding: chunked, gzip\r\n\r\nraw",
    b"HTTP/1.0 299 Tunnel\r\nTransfer-Encoding: chunked\r\n\r\nraw",
];

#[derive(Default)]
pub struct Signed<const NAME: usize>(pub Option<i64>);

impl<const NAME: usize> line::Capture for Signed<NAME> {
    fn query<const LINE: bool>(
        &mut self,
        _: Known,
        _: &[u8],
        entries: &mut Entries<'_, false, Uri<LINE>>,
    ) {
        if let Ok(value) = entries
            .field(NAME)
            .take_integer::<{ i64::MAX as u64 }, true, true>()
        {
            self.0 = Some(value as i64);
        }
    }
}

pub trait Request {
    fn request(&self) -> Vec<u8>;
}

impl Request for [u8] {
    fn request(&self) -> Vec<u8> {
        let mut raw = b"GET ".to_vec();
        raw.extend_from_slice(self);
        raw.extend_from_slice(b" HTTP/1.1\r\n");
        raw
    }
}
