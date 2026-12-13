use std::{
    io::{self, BufRead as _, BufReader, Read as _, Write as _},
    net::{SocketAddr, TcpStream},
    os::fd::AsFd as _,
    time::Duration,
};

use dope::core::{
    Backend,
    dope_sys::io::socket::option::{Kind, Source as _, Value},
};
use sark_ws::frame;

use crate::common::h1::ws::{Failure, bytes::Payload as _};

pub const OPENING: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
pub const ACCEPTED: &[u8] = b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n";
pub const BAD_KEY: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: bad\r\nSec-WebSocket-Version: 13\r\n\r\n";
pub const BAD_PATH: &[u8] = b"GET /other HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";

pub struct Peer(BufReader<TcpStream>);

impl Peer {
    pub fn try_new(bind: SocketAddr) -> io::Result<Self> {
        let sock = TcpStream::connect(bind)?;
        let timeout = Some(Duration::from_secs(5));
        sock.set_nodelay(true)?;
        sock.set_read_timeout(timeout)?;
        sock.set_write_timeout(timeout)?;
        Ok(Self(BufReader::new(sock)))
    }

    pub fn try_connect(bind: SocketAddr) -> Result<Self, Failure> {
        let mut peer = Self::try_new(bind)?;
        peer.try_send(OPENING)?;
        peer.try_bytes(ACCEPTED)?;
        Ok(peer)
    }

    pub fn try_hold(bind: SocketAddr) -> Result<Self, Failure> {
        let mut peer = Self::try_connect(bind)?;
        Backend::set(
            peer.stream().as_fd(),
            Kind::RECV_BUFFER,
            &Value::new(256 * 1024),
        )
        .map_err(Failure::Window)?;
        peer.try_send(&b"start".try_masked(0x2, true)?)?;
        peer.try_bytes(&[0x82, 127, 0, 0, 0, 0, 0, 64, 0, 0])?;
        Ok(peer)
    }

    pub fn stream(&self) -> &TcpStream {
        self.0.get_ref()
    }

    pub fn try_send(&self, wire: &[u8]) -> io::Result<()> {
        self.stream().write_all(wire)
    }

    pub fn try_status(&mut self, prefix: &[u8]) -> io::Result<()> {
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            assert_ne!(self.0.read_until(b'\n', &mut head)?, 0);
        }
        assert!(
            head.starts_with(prefix),
            "{}",
            String::from_utf8_lossy(&head)
        );
        Ok(())
    }

    pub fn try_bytes(&mut self, mut data: &[u8]) -> io::Result<()> {
        while !data.is_empty() {
            let buf = self.0.fill_buf()?;
            let n = data.len().min(buf.len());
            assert_ne!(n, 0, "early EOF with {} bytes left", data.len());
            assert_eq!(&buf[..n], &data[..n]);
            self.0.consume(n);
            data = &data[n..];
        }
        Ok(())
    }

    pub fn try_frame(&mut self, code: u8, data: &[u8]) -> Result<(), Failure> {
        let plan = frame::Plan::new(code, true, data.len(), false).map_err(Failure::Plan)?;
        let mut buf = [0; 10];
        let bytes = &mut buf[..plan.wire_len() - data.len()];
        self.0.read_exact(bytes)?;
        let head = frame::Head::parse(bytes, 0, data.len())
            .map_err(Failure::Frame)?
            .ok_or(Failure::Short)?;
        assert_eq!((head.opcode, head.fin, head.mask), (code, true, None));
        assert_eq!(head.payload_len(), data.len());
        Ok(self.try_bytes(data)?)
    }

    pub fn try_close(&mut self, code: u16) -> Result<(), Failure> {
        self.try_frame(0x8, &code.to_be_bytes())
    }

    pub fn try_eof(mut self) -> Result<(), Failure> {
        assert!(self.0.fill_buf()?.is_empty());
        Ok(())
    }
}
