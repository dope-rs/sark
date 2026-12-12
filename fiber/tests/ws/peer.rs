use std::{
    io::{self, ErrorKind, Read as _, Write as _},
    mem,
    net::{SocketAddr, TcpStream},
    time::Duration,
};

use sark_ws::frame;

pub const OPENING: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
pub const ACCEPTED: &[u8] = b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n";
pub const BAD_KEY: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: bad\r\nSec-WebSocket-Version: 13\r\n\r\n";
pub const BAD_PATH: &[u8] = b"GET /other HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";

#[derive(Debug)]
pub enum Read {
    Io(io::Error),
    Frame(frame::Error),
    Head(Vec<u8>),
}

pub trait Peer: Sized {
    fn try_socket(bind: SocketAddr) -> io::Result<Self>;
    fn try_connect(bind: SocketAddr) -> Result<(Self, Vec<u8>), Read>;
    fn try_upgrade(&self, buf: &mut Vec<u8>) -> Result<Vec<u8>, Read>;
    fn try_head(&self, buf: &mut Vec<u8>) -> io::Result<(Vec<u8>, Vec<u8>)>;
    fn try_next(&self, buf: &mut Vec<u8>) -> Result<(u8, Vec<u8>), Read>;
    fn try_all(&self) -> io::Result<Vec<u8>>;
}

impl Peer for TcpStream {
    fn try_socket(bind: SocketAddr) -> io::Result<Self> {
        let sock = Self::connect(bind)?;
        sock.set_nodelay(true)?;
        sock.set_read_timeout(Some(Duration::from_secs(5)))?;
        sock.set_write_timeout(Some(Duration::from_secs(5)))?;
        Ok(sock)
    }

    fn try_connect(bind: SocketAddr) -> Result<(Self, Vec<u8>), Read> {
        let mut sock = Self::try_socket(bind).map_err(Read::Io)?;
        sock.write_all(OPENING).map_err(Read::Io)?;
        let tail = sock.try_upgrade(&mut Vec::new())?;
        Ok((sock, tail))
    }

    fn try_upgrade(&self, buf: &mut Vec<u8>) -> Result<Vec<u8>, Read> {
        let (head, tail) = self.try_head(buf).map_err(Read::Io)?;
        if head != ACCEPTED {
            return Err(Read::Head(head));
        }
        Ok(tail)
    }

    fn try_head(&self, buf: &mut Vec<u8>) -> io::Result<(Vec<u8>, Vec<u8>)> {
        let mut sock = self;
        let mut tmp = [0u8; 1024];
        loop {
            if let Some(end) = buf.windows(4).position(|window| window == b"\r\n\r\n") {
                let tail = buf.split_off(end + 4);
                return Ok((mem::take(buf), tail));
            }
            let read = sock.read(&mut tmp)?;
            if read == 0 {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "HTTP response head",
                ));
            }
            buf.extend_from_slice(&tmp[..read]);
        }
    }

    fn try_next(&self, buf: &mut Vec<u8>) -> Result<(u8, Vec<u8>), Read> {
        let mut sock = self;
        let mut tmp = [0; 64 * 1024];
        loop {
            if let Some(head) = frame::Head::parse(buf, 0, usize::MAX).map_err(Read::Frame)?
                && buf.len() >= head.payload_end().get()
            {
                let payload = buf[head.start().get()..head.payload_end().get()].to_vec();
                buf.drain(..head.payload_end().get());
                return Ok((head.opcode, payload));
            }
            let read = sock.read(&mut tmp).map_err(Read::Io)?;
            if read == 0 {
                return Err(Read::Io(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "WebSocket frame",
                )));
            }
            buf.extend_from_slice(&tmp[..read]);
        }
    }

    fn try_all(&self) -> io::Result<Vec<u8>> {
        let mut sock = self;
        let mut all = Vec::new();
        sock.read_to_end(&mut all)?;
        Ok(all)
    }
}
