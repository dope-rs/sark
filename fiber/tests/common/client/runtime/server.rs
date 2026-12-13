use std::{
    io,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    str,
    sync::Arc,
    time::Duration,
};

use dope_tls::rustls;

use crate::common::client::runtime::sockets::{Error, Session};
use crate::common::client::tls::KEYS;

pub struct Server(TcpListener);

pub struct Peer(Session);

pub const RETAINED_PATHS: [&str; 5] = ["/held", "/retained", "/second", "/third", "/finish"];

impl Server {
    pub fn bind() -> io::Result<(Self, SocketAddr)> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let addr = listener.local_addr()?;
        Ok((Self(listener), addr))
    }

    fn config() -> Result<Arc<rustls::ServerConfig>, Error> {
        KEYS.try_server([], None).map_err(Error::Keys)
    }

    fn try_peer(&self, config: Arc<rustls::ServerConfig>) -> Result<Peer, Error> {
        let state = rustls::ServerConnection::new(config).map_err(Error::Tls)?;
        let (stream, _) = self.0.accept().map_err(Error::Io)?;
        stream.set_nodelay(true).map_err(Error::Io)?;
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .map_err(Error::Io)?;
        stream
            .set_write_timeout(Some(Duration::from_secs(10)))
            .map_err(Error::Io)?;
        Ok(Peer(Session::new(stream, state.into())))
    }

    fn try_ready(&self, config: Arc<rustls::ServerConfig>) -> Result<Peer, Error> {
        let mut peer = self.try_peer(config)?;
        peer.0.handshake()?;
        Ok(peer)
    }

    pub fn try_accept(&self) -> Result<Peer, Error> {
        self.try_ready(Self::config()?)
    }

    /// Omits close_notify so TCP FIN exposes the original truncated response.
    pub fn try_truncate(self, [paths @ .., last]: &[&str; 3]) -> Result<(), Error> {
        let config = Self::config()?;
        for path in paths {
            self.try_ready(Arc::clone(&config))?
                .try_request("POST", path)?;
        }
        self.try_ready(config)?.try_request("POST", last)
    }

    /// Defers replacement readiness until the client observes retirement.
    pub fn try_retained(self) -> Result<(), Error> {
        let config = Self::config()?;
        let [first, failed, second, third, finish] = RETAINED_PATHS;
        let mut previous = self.try_ready(Arc::clone(&config))?;
        let mut armed = self.try_ready(Arc::clone(&config))?;
        let closed = previous.try_request("POST", failed);
        drop(previous);
        closed?;
        let mut peer = self.try_peer(config)?;
        armed.try_request("GET", first)?;
        peer.0.handshake()?;
        armed.try_request("GET", second)?;
        armed.try_request("GET", third)?;
        for _ in 0..3 {
            armed.try_write(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")?;
        }
        peer.try_request("GET", finish)?;
        peer.try_write(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
    }
}

impl Peer {
    pub fn try_request(&mut self, method: &str, path: &str) -> Result<(), Error> {
        let mut start = 0;
        loop {
            let plain = &self.0.plain;
            if let Some(pos) = plain[start..]
                .windows(4)
                .position(|bytes| bytes == b"\r\n\r\n")
            {
                let end = start + pos + 4;
                let request = str::from_utf8(&plain[..end]).map_err(Error::Utf8)?;
                let found = request.lines().next();
                let target = found.and_then(|line| {
                    line.strip_prefix(method)?
                        .strip_prefix(' ')?
                        .strip_suffix(" HTTP/1.1")
                });
                if target != Some(path) {
                    return Err(Error::Request {
                        found: found.map(str::to_owned),
                        expected: format!("{method} {path} HTTP/1.1"),
                    });
                }
                self.0.plain.drain(..end);
                return Ok(());
            }
            start = plain.len().saturating_sub(3);
            if self.0.read()? == 0 {
                return Err(Error::Closed {
                    buffered: self.0.plain.len(),
                });
            }
        }
    }

    pub fn try_write(&mut self, plain: &[u8]) -> Result<(), Error> {
        self.0.write(plain)
    }

    /// Waits for TLS closure or transport EOF and rejects leftover plaintext.
    pub fn try_closed(&mut self) -> Result<(), Error> {
        while self.0.read()? != 0 {}
        if self.0.plain.is_empty() {
            return Ok(());
        }
        Err(Error::Closed {
            buffered: self.0.plain.len(),
        })
    }
}
