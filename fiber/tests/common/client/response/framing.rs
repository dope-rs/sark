pub const CHUNK: usize = 16 * 1024;
pub const CHUNKS: usize = 160;
pub const BODY: usize = 16 * 1024 * 1024;
pub const CLOSE: &str =
    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
pub const PERSISTENT: &str = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";

pub const CHUNKED: &[u8] =
    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n\
     5\r\nhello\r\n7\r\n, world\r\n0\r\n\r\n";

pub(crate) fn chunks(head: &str, size: usize, fill: &[u8], tail: &[u8]) -> Vec<u8> {
    let prefix = format!("{size:x}\r\n");
    let mut wire =
        Vec::with_capacity(head.len() + fill.len() * (prefix.len() + size + 2) + 3 + tail.len());
    wire.extend_from_slice(head.as_bytes());
    for &byte in fill {
        wire.extend_from_slice(prefix.as_bytes());
        wire.resize(wire.len() + size, byte);
        wire.extend_from_slice(b"\r\n");
    }
    wire.extend_from_slice(b"0\r\n");
    wire.extend_from_slice(tail);
    wire
}

pub const TRAILERS: &[u8] =
    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n\
     3\r\nabc\r\n3\r\ndef\r\n0\r\nX-Checksum: 42\r\n\r\n";

pub const BUFFERED_EOF: &[u8] = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nbody until EOF";

pub const STREAM_EOF: &[u8] = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nstreamed body";

pub const INFO: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n\
         HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
