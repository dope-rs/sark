use sark_client::protocol::codec::output;

pub const CHUNK: usize = output::DATA_LIMIT;
pub const BODY_LEN: usize = CHUNK * 2;

pub fn wire() -> Vec<u8> {
    let mut wire = Vec::with_capacity(BODY_LEN + 256);
    wire.extend_from_slice(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\nX-Origin: fixture\r\nTrailer: X-Checksum\r\n\r\n",
    );
    wire.extend_from_slice(format!("{CHUNK:x}\r\n").as_bytes());
    wire.resize(wire.len() + CHUNK, b'a');
    wire.extend_from_slice(b"\r\n");
    wire.extend_from_slice(format!("{CHUNK:x}\r\n").as_bytes());
    wire.resize(wire.len() + CHUNK, b'b');
    wire.extend_from_slice(b"\r\n0\r\nX-Checksum: 42\r\n\r\n");
    wire
}
