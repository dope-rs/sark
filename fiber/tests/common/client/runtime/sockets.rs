use std::{
    convert::Infallible,
    io::{self, Read as _, Write as _},
    net::{Ipv4Addr, Shutdown, SocketAddr, TcpStream},
    str,
    sync::Arc,
    time::Duration,
    vec::Drain,
};

use dope_tls::rustls;
use o3::base::marker::ThreadBound;
use sark_core::http::{
    h1::{
        framing,
        head::{Limit, ParseError, response::State},
    },
    payload::response::Method,
};

pub const UPLOAD_CHUNK: [u8; 8192] = [b'x'; 8192];

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Keys(dope_tls::Error),
    Tls(rustls::Error),
    Truncated,
    Closed {
        buffered: usize,
    },
    Handshake {
        exchanges: usize,
    },
    Stalled,
    Utf8(str::Utf8Error),
    Request {
        found: Option<String>,
        expected: String,
    },
    Head(ParseError<Infallible>),
    Framing(framing::Error),
    MissingLength,
    Overflow {
        head: usize,
        body: usize,
    },
}

pub struct Tls(Session);

pub(super) struct Session {
    stream: TcpStream,
    state: rustls::Connection,
    pub(super) plain: Vec<u8>,
    peer_closed: bool,
    _bound: ThreadBound,
}

pub struct Plain {
    stream: TcpStream,
    buffered: Vec<u8>,
}

pub struct Response<'a> {
    status: u16,
    header: usize,
    frame: Drain<'a, u8>,
}

impl Response<'_> {
    pub fn head(&self) -> &[u8] {
        &self.frame.as_slice()[..self.header]
    }

    pub fn parts(&self) -> (u16, &[u8]) {
        (self.status, &self.frame.as_slice()[self.header..])
    }
}

pub trait Receive {
    fn buffer(&mut self) -> &mut Vec<u8>;
    fn receive(&mut self) -> Result<usize, Error>;

    fn fill(&mut self) -> Result<(), Error> {
        match self.receive()? {
            0 => Err(Error::Closed {
                buffered: self.buffer().len(),
            }),
            _ => Ok(()),
        }
    }

    fn response(&mut self) -> Result<Response<'_>, Error> {
        let parsed = loop {
            let mut cursor = State::new(self.buffer().as_slice(), Method::Other, Limit::RESPONSE);
            if let Some(head) = cursor.scan().map_err(Error::Head)? {
                break head.admit().map_err(Error::Framing)?;
            }
            self.fill()?;
        };
        let framing::ResponseBody::Fixed(body) = parsed.body() else {
            return Err(Error::MissingLength);
        };
        let header = parsed.wire_len().get() as usize;
        let end = header
            .checked_add(body)
            .ok_or(Error::Overflow { head: header, body })?;
        while self.buffer().len() < end {
            self.fill()?;
        }
        Ok(Response {
            status: parsed.status().as_u16(),
            header,
            frame: self.buffer().drain(..end),
        })
    }
}

impl Plain {
    pub fn connect(addr: SocketAddr) -> Result<Self, Error> {
        Ok(Self {
            stream: connect(addr).map_err(Error::Io)?,
            buffered: Vec::new(),
        })
    }

    pub fn request(&mut self, path: &str, addr: SocketAddr) -> Result<(), Error> {
        let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\n\r\n");
        self.write(request.as_bytes())
    }

    pub fn write(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.stream.write_all(bytes).map_err(Error::Io)
    }
}

impl Receive for Plain {
    fn buffer(&mut self) -> &mut Vec<u8> {
        &mut self.buffered
    }

    fn receive(&mut self) -> Result<usize, Error> {
        let mut chunk = [0; 8192];
        let read = self.stream.read(&mut chunk).map_err(Error::Io)?;
        self.buffered.extend_from_slice(&chunk[..read]);
        Ok(read)
    }
}

impl Tls {
    pub fn connect(addr: SocketAddr, config: Arc<rustls::ClientConfig>) -> Result<Self, Error> {
        let state = rustls::ClientConnection::new(config, Ipv4Addr::LOCALHOST.into())
            .map_err(Error::Tls)?;
        let mut client = Session::new(connect(addr).map_err(Error::Io)?, state.into());
        client.handshake()?;
        Ok(Self(client))
    }

    pub fn request(&mut self, path: &str, addr: SocketAddr) -> Result<(), Error> {
        let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\n\r\n");
        self.write(request.as_bytes())
    }

    pub fn write(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.0.write(bytes)
    }

    pub fn close(mut self) -> Result<Vec<u8>, Error> {
        self.0.state.send_close_notify();
        self.0.flush()?;
        self.finish()
    }

    pub fn close_after(mut self, bytes: &[u8]) -> Result<Vec<u8>, Error> {
        self.0.state.writer().write_all(bytes).map_err(Error::Io)?;
        self.0.state.send_close_notify();
        let mut records = Vec::new();
        while self.0.state.wants_write() {
            if self.0.state.write_tls(&mut records).map_err(Error::Io)? == 0 {
                return Err(Error::Stalled);
            }
        }
        self.0.stream.write_all(&records).map_err(Error::Io)?;
        self.finish()
    }

    fn finish(mut self) -> Result<Vec<u8>, Error> {
        self.0.stream.shutdown(Shutdown::Write).map_err(Error::Io)?;
        while self.0.read()? != 0 {}
        if self.0.peer_closed {
            Ok(self.0.plain)
        } else {
            Err(Error::Truncated)
        }
    }
}

impl Receive for Tls {
    fn buffer(&mut self) -> &mut Vec<u8> {
        &mut self.0.plain
    }

    fn receive(&mut self) -> Result<usize, Error> {
        self.0.read()
    }
}

impl Session {
    pub(super) fn new(stream: TcpStream, state: rustls::Connection) -> Self {
        Self {
            stream,
            state,
            plain: Vec::new(),
            peer_closed: false,
            _bound: ThreadBound::NEW,
        }
    }

    pub(super) fn handshake(&mut self) -> Result<(), Error> {
        for _ in 0..64 {
            self.flush()?;
            if !self.state.is_handshaking() {
                return Ok(());
            }
            if self.read()? == 0 {
                return Err(Error::Closed {
                    buffered: self.plain.len(),
                });
            }
        }
        Err(Error::Handshake { exchanges: 64 })
    }

    pub(super) fn read(&mut self) -> Result<usize, Error> {
        self.flush()?;
        let read = self.state.read_tls(&mut self.stream).map_err(Error::Io)?;
        if read == 0 {
            return Ok(0);
        }
        let state = self.state.process_new_packets().map_err(Error::Tls)?;
        self.peer_closed |= state.peer_has_closed();
        match self.state.reader().read_to_end(&mut self.plain) {
            Ok(_) => {}
            Err(cause) if cause.kind() == io::ErrorKind::WouldBlock => {}
            Err(cause) => return Err(Error::Io(cause)),
        }
        self.flush()?;
        Ok(read)
    }

    pub(super) fn write(&mut self, mut bytes: &[u8]) -> Result<(), Error> {
        while !bytes.is_empty() {
            self.flush()?;
            let written = self.state.writer().write(bytes).map_err(Error::Io)?;
            if written == 0 {
                return Err(Error::Stalled);
            }
            bytes = &bytes[written..];
        }
        self.flush()
    }

    fn flush(&mut self) -> Result<(), Error> {
        while self.state.wants_write() {
            if self.state.write_tls(&mut self.stream).map_err(Error::Io)? == 0 {
                return Err(Error::Stalled);
            }
        }
        Ok(())
    }
}

fn connect(addr: SocketAddr) -> io::Result<TcpStream> {
    let stream = TcpStream::connect(addr)?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    stream.set_write_timeout(Some(Duration::from_secs(3)))?;
    Ok(stream)
}
