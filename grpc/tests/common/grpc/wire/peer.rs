use std::{
    io::{self, Read, Write},
    net::{SocketAddr, TcpStream},
    ops::ControlFlow,
    time::Duration,
};

use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{config, event, machine::Connection},
    frame::{Ack, controls, numbers::ErrorCode},
    stream::Id,
};
use sark_http::field::metadata::block::Response;
use sark_http::field::{self, Entry, Lower, Pseudo, Value};
use sark_http::literal;

use crate::common::grpc::wire::Failure;

pub struct Peer<'d> {
    socket: TcpStream,
    pub client: Connection<'d, Response>,
    input: [u8; 4096],
}

impl Peer<'_> {
    pub fn try_config(addr: SocketAddr, config: config::Config) -> Result<Self, Failure> {
        let socket =
            TcpStream::connect_timeout(&addr, Duration::from_secs(2)).map_err(Failure::Io)?;
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .map_err(Failure::Io)?;
        socket
            .set_write_timeout(Some(Duration::from_secs(2)))
            .map_err(Failure::Io)?;
        Ok(Self {
            socket,
            client: Connection::<Response>::with_config(config).map_err(Failure::Config)?,
            input: [0; 4096],
        })
    }

    pub fn try_rejected<const N: usize>(
        addr: SocketAddr,
        path: &[u8],
        boundary: Boundary,
    ) -> Result<[ErrorCode; N], Failure> {
        let mut peer = Self::try_config(
            addr,
            config::Config {
                local_settings: config::Settings {
                    max_header_list_size: Some(1),
                    ..config::Settings::DEFAULT
                },
                ..config::Config::default()
            },
        )?;
        let held = peer
            .client
            .egress()
            .request(
                Self::try_headers(b"/benchmark.BenchmarkService/GetSum").map_err(Failure::Field)?,
                Boundary::More,
            )
            .map_err(Failure::Protocol)?;
        peer.try_send(held, &[0; 3], Boundary::More)?;
        let mut codes = [ErrorCode::NoError; N];
        for code in &mut codes {
            let stream = peer
                .client
                .egress()
                .request(Self::try_headers(path).map_err(Failure::Field)?, boundary)
                .map_err(Failure::Protocol)?;
            peer.try_flush()?;
            *code = 'reset: loop {
                peer.try_read()?;
                while let Some(item) = peer.client.next_event() {
                    let code = match item.get() {
                        event::Event::StreamReset {
                            stream_id: id,
                            error,
                            ..
                        } if id.id() == stream => Some(*error),
                        _ => None,
                    };
                    item.discard();
                    if let Some(code) = code {
                        break 'reset code;
                    }
                }
            };
        }
        Ok(codes)
    }

    pub fn try_send(&mut self, id: Id, body: &[u8], boundary: Boundary) -> Result<(), Failure> {
        let actual = self
            .client
            .egress()
            .try_send(id, body, boundary)
            .map_err(Failure::Protocol)?;
        let expected = body.len();
        if actual != ControlFlow::Continue(expected) {
            return Err(Failure::Send { actual, expected });
        }
        Ok(())
    }

    pub fn try_flush(&mut self) -> Result<(), Failure> {
        loop {
            let bytes = self.client.protocol().output().0;
            if bytes.is_empty() {
                return Ok(());
            }
            let len = bytes.len();
            self.socket.write_all(bytes).map_err(Failure::Io)?;
            self.client.consume(len);
        }
    }

    pub fn try_window(&mut self, value: u8) -> Result<(), Failure> {
        let params = [0, 4, 0, 0, 0, value];
        let frame = controls::Settings::new(Ack::Required, &params).ok_or(Failure::Settings)?;
        let mut wire = Vec::new();
        frame.encode(&mut wire).map_err(Failure::Encode)?;
        self.socket.write_all(&wire).map_err(Failure::Io)
    }

    pub fn try_read(&mut self) -> Result<(), Failure> {
        if self
            .client
            .ingress()
            .resume()
            .map_err(Failure::Protocol)?
            .is_ready()
        {
            return Ok(());
        }
        let read = self.socket.read(&mut self.input).map_err(Failure::Io)?;
        if read == 0 {
            return Err(Failure::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "streaming trailers",
            )));
        }
        self.client
            .ingress()
            .ingest(&self.input[..read])
            .map(|_| ())
            .map_err(Failure::Protocol)
    }

    pub fn try_deadline<'a>(
        path: &'a [u8],
        timeout: &'a [u8],
    ) -> Result<[Entry<'a>; 7], field::Error> {
        let [method, scheme, path, host, kind, te] = Self::try_headers(path)?;
        let timeout = Entry::new(
            literal!(Lower::try_bytes(b"grpc-timeout")),
            Value::try_bytes(timeout)?,
        );
        Ok([method, scheme, path, host, kind, te, timeout])
    }

    pub fn try_headers(path: &[u8]) -> Result<[Entry<'_>; 6], field::Error> {
        Ok([
            Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"POST"))),
            Entry::pseudo(Pseudo::Scheme, literal!(Value::try_bytes(b"http"))),
            Entry::pseudo(Pseudo::Path, Value::try_bytes(path)?),
            Entry::pseudo(Pseudo::Authority, literal!(Value::try_bytes(b"localhost"))),
            Entry::new(
                literal!(Lower::try_bytes(b"content-type")),
                literal!(Value::try_bytes(b"application/grpc+proto")),
            ),
            Entry::new(
                literal!(Lower::try_bytes(b"te")),
                literal!(Value::try_bytes(b"trailers")),
            ),
        ])
    }
}
