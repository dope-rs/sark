use std::{
    cell::Cell,
    io::{self, Read, Write},
    marker::PhantomPinned,
    net::TcpStream,
    ops::ControlFlow,
    str::Utf8Error,
    time::Duration,
};

use sark_ws::{frame, server, server::app::Sink, upgrade};

pub mod borrowed;
mod closing;
pub use closing::Closing;
pub mod meter;

#[derive(Debug)]
pub enum Error {
    Read(io::Error),
    Write(io::Error),
    Text(Utf8Error),
    Missing,
    Key(upgrade::KeyError),
}

pub struct Upgrade<'a> {
    stream: &'a TcpStream,
}

impl<'a> Upgrade<'a> {
    pub fn new(stream: &'a TcpStream) -> Self {
        Self { stream }
    }
    pub fn try_head(&self) -> io::Result<Vec<u8>> {
        let mut stream = self.stream;
        stream.set_read_timeout(Some(Duration::from_secs(3)))?;
        let mut head = Vec::new();
        let mut chunk = [0; 1024];
        loop {
            let scan = head.len().saturating_sub(3);
            let read = stream.read(&mut chunk)?;
            if read == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            head.extend_from_slice(&chunk[..read]);
            if head[scan..].windows(4).any(|window| window == b"\r\n\r\n") {
                return Ok(head);
            }
        }
    }

    pub fn try_open(&self) -> Result<Vec<u8>, Error> {
        let head = self.try_head().map_err(Error::Read)?;
        self.try_respond(&head)?;
        Ok(head)
    }

    pub fn try_respond(&self, head: &[u8]) -> Result<(), Error> {
        let accept = Self::try_key(head)?;
        let mut stream = self.stream;
        stream.write_all(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ").map_err(Error::Write)?;
        stream.write_all(&accept).map_err(Error::Write)?;
        stream.write_all(b"\r\n\r\n").map_err(Error::Write)
    }

    pub fn try_key(head: &[u8]) -> Result<[u8; 28], Error> {
        let req = str::from_utf8(head).map_err(Error::Text)?;
        let value = req
            .split("\r\n")
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| value.trim())
            })
            .ok_or(Error::Missing)?;
        Ok(upgrade::Key::parse(value.as_bytes())
            .map_err(Error::Key)?
            .accept())
    }
}

pub struct Reply<'a> {
    pub text: &'a str,
    pub _pin: PhantomPinned,
    pub failed: &'a dyn Fn(server::Error),
}

impl Sink for Reply<'_> {
    type Capacity = frame::Plan;

    fn message(
        &self,
        message: server::Message<'_>,
        out: server::Single<'_>,
    ) -> Result<ControlFlow<()>, server::Error> {
        if matches!(message, server::Message::Text("ping")) {
            out.try_send(server::Message::Text(self.text))?;
        }
        Ok(ControlFlow::Continue(()))
    }

    fn failed(&self, error: server::Error) {
        (self.failed)(error);
    }
}

pub mod saturate;

pub struct Limited(pub Cell<Option<server::Error>>);

impl Sink for Limited {
    type Capacity = usize;

    fn capacity(&self, _: usize) -> Result<usize, server::Error> {
        Ok(4)
    }

    fn message(
        &self,
        _: server::Message<'_>,
        mut out: server::Response<'_>,
    ) -> Result<ControlFlow<()>, server::Error> {
        out.try_text("ok")?;
        out.try_text("!")?;
        Ok(ControlFlow::Continue(()))
    }

    fn failed(&self, error: server::Error) {
        self.0.set(Some(error));
    }
}
