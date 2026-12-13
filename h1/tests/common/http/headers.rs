use sark_core::http::h1::head::response::Coding;

pub const OPAQUE: &[u8] = b"\x80\xff\tready";
pub const REPEATED: &[u8] = b"HTTP/1.1 200 OK\r\nSet-Cookie: a=1\r\nSet-Cookie: \x80\xff\tready\r\nContent-Length: 0\r\n\r\n";
pub const TRAILERS: &[u8] = b"HTTP/1.1 200 OK\r\nx-head: head\r\ntransfer-encoding: chunked\r\n\r\n0\r\nX-Tail: \x80\xff\tready\r\n\r\n";
pub const STATUS: &[u8] = b"HTTP/1.1 599 High\r\nContent-Length: 0\r\n\r\n";
pub const EOF_BODY: &[u8] = b"HTTP/1.1 200 OK\r\n\r\nbody";

pub const CASES: [(&[u8], Coding); 4] = [
    (
        b"HTTP/1.1 200 OK\r\nContent-Encoding: GZip\r\n\r\n",
        Coding::Gzip,
    ),
    (
        b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Encoding: gzip\r\n\r\n",
        Coding::Unsupported,
    ),
    (
        b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip, br\r\n\r\n",
        Coding::Unsupported,
    ),
    (b"HTTP/1.1 200 OK\r\n\r\n", Coding::None),
];
