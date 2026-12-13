use std::{net::SocketAddr, num, os::fd::AsFd as _, str, string, time::Duration};

use dope_test::harness::peer::{self, Stream};

#[derive(Debug)]
pub enum Error {
    Io(peer::Error),
    Utf8(str::Utf8Error),
    Body(string::FromUtf8Error),
    Status(num::ParseIntError),
    MissingStatus,
    Length(num::ParseIntError),
    Overflow { head: usize, body: usize },
    Closed { buffered: usize },
}

impl From<peer::Error> for Error {
    fn from(error: peer::Error) -> Self {
        Self::Io(error)
    }
}

pub struct Peer<'a> {
    pub(crate) socket: Stream<'a>,
    pub(crate) buffered: Vec<u8>,
}

impl<'a> Peer<'a> {
    pub fn new(socket: Stream<'a>) -> Self {
        Self {
            socket,
            buffered: Vec::new(),
        }
    }

    pub fn try_connect(bind: SocketAddr) -> Result<Self, peer::Error> {
        let socket = peer::Peer::at(bind).try_connect()?;
        socket.set_nodelay(true)?;
        socket.read_wait(Some(Duration::from_secs(5)))?;
        Ok(Self::new(socket))
    }

    pub fn try_open(bind: SocketAddr, timeout: Duration) -> Result<Self, peer::Error> {
        let socket = peer::Peer::at(bind).try_read(timeout)?;
        socket.set_nodelay(true)?;
        Ok(Self::new(socket))
    }

    pub fn try_bounded(bind: SocketAddr) -> Result<Self, peer::Error> {
        use dope::core::{Backend, dope_sys::io::socket::option};
        let peer = Self::try_connect(bind)?;
        for kind in [option::Kind::RECV_BUFFER, option::Kind::SEND_BUFFER] {
            <Backend as option::Source>::set(
                peer.socket.as_fd(),
                kind,
                &option::Value::new(16 * 1024),
            )?;
        }
        Ok(peer)
    }

    pub fn try_text(&mut self) -> Result<(u16, String), Error> {
        let (status, body) = self.try_response()?;
        Ok((status, String::from_utf8(body).map_err(Error::Body)?))
    }

    pub fn try_exchange(&mut self, wire: &[u8]) -> Result<(u16, Vec<u8>), Error> {
        self.socket.write_all(wire)?;
        self.try_response()
    }

    pub fn try_quota(bind: SocketAddr, request: &[u8]) -> Result<(u16, Self), Error> {
        let mut peer = Self::try_connect(bind)?;
        let (status, _) = peer.try_exchange(request)?;
        Ok((status, peer))
    }

    pub fn try_ok(&mut self, expected: &[u8]) -> Result<(), Error> {
        let (status, body) = self.try_response()?;
        assert_eq!((status, body.as_slice()), (200, expected));
        Ok(())
    }

    pub fn try_closed(&mut self) -> Result<(), Error> {
        assert!(self.buffered.is_empty());
        assert_eq!(self.socket.read(&mut [0; 1])?, 0);
        Ok(())
    }

    pub fn try_response(&mut self) -> Result<(u16, Vec<u8>), Error> {
        let mut incoming = [0u8; 4096];
        let mut start = 0;
        let end = loop {
            if let Some(end) = self.buffered[start..]
                .windows(4)
                .position(|bytes| bytes == b"\r\n\r\n")
            {
                break start + end;
            }
            start = self.buffered.len().saturating_sub(3);
            self.try_read(&mut incoming)?;
        };
        let body = end + 4;
        let head = str::from_utf8(&self.buffered[..end]).map_err(Error::Utf8)?;
        let status = head
            .split_whitespace()
            .nth(1)
            .ok_or(Error::MissingStatus)?
            .parse()
            .map_err(Error::Status)?;
        let len = head
            .split("\r\n")
            .filter_map(|line| line.split_once(':'))
            .find_map(|(name, value)| name.eq_ignore_ascii_case("content-length").then_some(value))
            .map(|value| value.trim().parse::<usize>())
            .transpose()
            .map_err(Error::Length)?
            .unwrap_or_default();
        let total = body.checked_add(len).ok_or(Error::Overflow {
            head: body,
            body: len,
        })?;
        while self.buffered.len() < total {
            self.try_read(&mut incoming)?;
        }
        let content = self.buffered[body..total].to_vec();
        self.buffered.drain(..total);
        Ok((status, content))
    }

    fn try_read(&mut self, incoming: &mut [u8]) -> Result<(), Error> {
        let received = self.socket.read(incoming).map_err(Error::Io)?;
        if received == 0 {
            return Err(Error::Closed {
                buffered: self.buffered.len(),
            });
        }
        self.buffered.extend_from_slice(&incoming[..received]);
        Ok(())
    }
}
