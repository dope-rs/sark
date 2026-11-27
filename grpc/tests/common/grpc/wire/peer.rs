use std::{
    io::{self, Read},
    net::{SocketAddr, TcpStream},
    time::Duration,
};

use dope::core::executor;
use dope_test::fibers;
use o3::alloc::VecExt;
use sark_core::manifold::stream::Boundary;
use sark_grpc::client::session;
use sark_h2::{
    ClientRole, ServerRole,
    conn::{config, event, machine::Connection},
    frame::numbers::ErrorCode,
    stream,
};
use sark_http::field::{self, Entry, Lower, Value};

use crate::common::grpc::{
    session::fairness::{Client as _, Fairness},
    wire::{Failure, transfer},
};

pub struct Peer<'d> {
    pub socket: TcpStream,
    pub client: Connection<'d, ClientRole>,
    input: [u8; 4096],
}

pub struct Live<'a, A> {
    socket: &'a TcpStream,
    app: &'a mut A,
}

impl<'a, A> Live<'a, A> {
    pub fn try_new(socket: &'a TcpStream, app: &'a mut A) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        Ok(Self { socket, app })
    }
}

impl<'app, 'life, 'd, D, Report, Q> Read
    for Live<'_, executor::session::App<'app, 'life, 'd, D, Report, Q>>
where
    D: executor::raw::App<'d>,
    Report: dope::core::io::Report,
    Q: executor::Startup,
{
    fn read(&mut self, input: &mut [u8]) -> io::Result<usize> {
        let mut socket = self.socket;
        fibers::TEST
            .try_run(self.app, dope_fiber::fiber!('_ => async move {
                loop {
                    match socket.read(input) {
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            fibers::Yield::new().await;
                        }
                        result => return result,
                    }
                }
            }))
            .expect("drive server until peer read")
    }
}

impl<'d> Peer<'d> {
    pub fn try_server(
        client: &mut session::Session<'_, 'd>,
    ) -> Result<(Connection<'d, ServerRole>, Vec<stream::Key>), Failure> {
        let mut server = Connection::<ServerRole>::try_new().map_err(Failure::Config)?;
        let request = client.outbound();
        let len = request.len();
        server.ingress().ingest(request).map_err(Failure::Request)?;
        client.drain(len).map_err(Failure::Drive)?;
        let mut streams = Vec::new();
        while let Some(event) = server.ingress().poll_event() {
            if let event::Event::Headers { stream_id: id, .. } = event {
                VecExt::try_reserve(&mut streams, 1).map_err(Failure::Reserve)?;
                streams.push(id);
            }
        }
        Ok((server, streams))
    }

    pub fn try_reset(
        client: &mut session::Session<'_, 'd>,
    ) -> Result<usize, Failure> {
        let (mut server, streams) = Self::try_server(client)?;
        let count = streams.len();
        for stream in streams {
            server
                .streams()
                .try_cancel(stream, ErrorCode::Cancel)
                .map_err(sark_h2::conn::Error::InactiveStream)
                .map_err(Failure::Protocol)?;
        }
        transfer::try_response(client, &mut server)?;
        Ok(count)
    }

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
            client: Connection::<ClientRole>::with_config(config).map_err(Failure::Config)?,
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
        let mut codes = [ErrorCode::NoError; N];
        for code in &mut codes {
            let stream = peer
                .client
                .streams()
                .headers()
                .request(Self::try_headers(path).map_err(Failure::Field)?, boundary)
                .map_err(Failure::Protocol)?;
            peer.try_flush()?;
            *code = 'reset: loop {
                peer.try_read()?;
                while let Some(item) = peer.client.ingress().poll_event() {
                    if let event::Event::StreamReset {
                        stream_id: id,
                        error,
                        ..
                    } = item
                        && id.id() == stream
                    {
                        break 'reset error;
                    }
                }
            };
        }
        Ok(codes)
    }

    pub fn try_flush(&mut self) -> Result<(), Failure> {
        self.client.try_flush(&self.socket).map_err(Failure::Io)
    }

    pub fn try_read(&mut self) -> Result<(), Failure> {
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
            .map_err(Failure::Protocol)
    }

    pub(in crate::common) fn try_headers(path: &[u8]) -> Result<impl field::Source, field::Error> {
        const OWNER: &[Entry<'static>; 1] = &[Entry::new(
            field::literal!(Lower::try_bytes(b"x-owner-request")),
            field::literal!(Value::try_bytes(b"retained-through-response")),
        )];
        Ok((Fairness::try_headers(path)?, OWNER))
    }
}
