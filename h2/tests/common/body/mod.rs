use sark_core::route::Schema;
use std::{
    convert::Infallible,
    io::{self, Read, Write},
    net::{self, TcpStream},
    ops::ControlFlow,
    task::Poll,
    time::Duration,
};

use dope::{
    core::{
        driver::{
            route::{KeyTag, table::conn},
            settings,
            settings::errors,
        },
        io::{socket, socket::option::Switch},
    },
    manifold::{app::env::quota::PerIp, network::listener::config::Prepared},
    net::tcp,
};
use dope_test::harness::{
    scenario::run,
    server::{self, Pair},
};
use o3::buffer::{resident::bound, segments, storage::Shared};
use sark_core::manifold::{Invoke, Route, stream::Boundary};
use sark_h2::{
    conn::{
        DataBlock, Error, config,
        event::{self, Event},
        machine::{Connection, ready},
    },
    frame::{Ack, numbers},
    server::{Config, ConfigError, runtime, service, service::Request},
    stream::Id,
};
use sark_http::field::date::Omit;
use sark_http::field::metadata::block;
use sark_http::payload::response::dispatch::route::{Policy, PolicyOf};
use sark_http::{
    field::{
        self,
        metadata::section::rules::{RejectPush, RetainRaw},
    },
    literal,
    payload::response::{Output, dispatch, headers, status::Code},
    request::Source,
};

use crate::common::headers::{TEXT, entry};
use crate::common::session::{self, Connect};

pub mod bounded;
pub mod fairness;
pub mod trailers;

pub const PROBE: [u8; 8] = *b"retained";

pub const LIMITS: Config = Config {
    max_request_body_bytes: 64 << 10,
    max_request_body_chunks: 4 << 10,
    max_connection_body_bytes: 64 << 10,
    max_connection_body_chunks: 16 << 10,
    max_outbound_bytes: 64 << 10,
};

pub(crate) fn try_plan(
    config: Config,
    bind: net::SocketAddr,
) -> Result<runtime::Plan<KeyTag<0>>, ConfigError> {
    runtime::Plan::new(
        Prepared {
            bind,
            connections: conn::Capacity::fixed::<4>(),
            per_ip: Some(PerIp::fixed::<4>()),
            direct_flights: Default::default(),
            backlog: socket::Backlog::fixed::<16>(),
            stream: tcp::StreamConfig {
                no_delay: Some(Switch::On),
                ..Default::default()
            },
            transport: socket::Config::for_tcp(Some(socket::Reuse::Port), None),
            egress: Default::default(),
        },
        settings::Receive::fixed::<2, { 64 << 10 }>(),
        config,
    )
}

#[derive(Debug)]
pub enum SetupError {
    Plan(ConfigError),
    Claim(errors::Claim),
}

#[derive(Debug)]
pub enum ReadError {
    Bind(server::Error),
    Run(run::Error<SetupError>),
    Field(field::Error),
    Config(config::Error),
    Io(io::Error),
    Protocol(Error),
    Closed,
    Send(DataBlock),
}

pub trait Peer<'d> {
    fn try_request(
        &mut self,
        path: &[u8],
        length: &[u8],
        boundary: Boundary,
    ) -> Result<Id, ReadError>;
    fn try_send_all(&mut self, id: Id, bytes: &[u8], fin: bool) -> Result<(), ReadError>;
    fn try_flush<W: Write>(&mut self, socket: &mut W) -> io::Result<()>;
    fn try_event<'a>(
        &'a mut self,
        socket: &mut TcpStream,
        input: &mut [u8],
    ) -> Result<
        ready::raw::Incoming<
            'a,
            'd,
            block::Response,
            RetainRaw,
            Shared,
            RejectPush,
            event::Retirement,
        >,
        ReadError,
    >;
    fn try_ping(&mut self, socket: &mut TcpStream) -> Result<(), ReadError>;
    fn try_read(&mut self, socket: &mut TcpStream, id: Id) -> Result<Vec<u8>, ReadError>;
    fn try_reset(
        &mut self,
        socket: &mut TcpStream,
        id: Id,
    ) -> Result<numbers::ErrorCode, ReadError>;
}

impl<'d> Peer<'d> for Connection<'d, block::Response> {
    fn try_request(
        &mut self,
        path: &[u8],
        length: &[u8],
        boundary: Boundary,
    ) -> Result<Id, ReadError> {
        let fields = [
            literal!(entry(b":method", b"POST")),
            literal!(entry(b":scheme", b"http")),
            entry(b":path", path).map_err(ReadError::Field)?,
            literal!(entry(b":authority", b"localhost")),
            entry(b"content-length", length).map_err(ReadError::Field)?,
        ];
        self.egress()
            .request(fields, boundary)
            .map_err(ReadError::Protocol)
    }

    fn try_send_all(&mut self, id: Id, bytes: &[u8], fin: bool) -> Result<(), ReadError> {
        let mut offset = 0;
        while offset < bytes.len() {
            let written = self
                .egress()
                .try_send(
                    id,
                    &bytes[offset..],
                    if fin { Boundary::End } else { Boundary::More },
                )
                .map_err(ReadError::Protocol)?;
            let written = match written {
                ControlFlow::Continue(count) => count,
                ControlFlow::Break(block) => return Err(ReadError::Send(block)),
            };
            offset += written;
        }
        Ok(())
    }

    fn try_flush<W: Write>(&mut self, socket: &mut W) -> io::Result<()> {
        loop {
            let bytes = self.protocol().output().0;
            if bytes.is_empty() {
                return Ok(());
            }
            let len = bytes.len();
            socket.write_all(bytes)?;
            socket.flush()?;
            self.consume(len);
        }
    }

    fn try_event<'a>(
        &'a mut self,
        socket: &mut TcpStream,
        input: &mut [u8],
    ) -> Result<
        ready::raw::Incoming<
            'a,
            'd,
            block::Response,
            RetainRaw,
            Shared,
            RejectPush,
            event::Retirement,
        >,
        ReadError,
    > {
        while !self.has_event() {
            self.try_flush(socket).map_err(ReadError::Io)?;
            let result = match self.ingress().resume() {
                Ok(Poll::Pending) => {
                    let read = socket.read(input).map_err(ReadError::Io)?;
                    if read == 0 {
                        return Err(ReadError::Closed);
                    }
                    self.ingress().ingest(&input[..read])
                }
                result => result,
            };
            match result {
                Err(Error::HeaderDecodeFull { .. } | Error::PayloadFull { .. })
                    if self.has_event() => {}
                result => {
                    let _ = result.map_err(ReadError::Protocol)?;
                }
            }
        }
        match self.next_event() {
            Some(event) => Ok(event),
            None => unreachable!("event"),
        }
    }

    fn try_ping(&mut self, socket: &mut TcpStream) -> Result<(), ReadError> {
        let mut input = [0; 16 * 1024];
        loop {
            let event = self.try_event(socket, &mut input)?;
            let done = matches!(
                *event.get(),
                Event::Ping { ack: Ack::Complete, opaque } if opaque == PROBE
            );
            event.discard();
            if done {
                return Ok(());
            }
        }
    }

    fn try_read(&mut self, socket: &mut TcpStream, id: Id) -> Result<Vec<u8>, ReadError> {
        let mut body = Vec::new();
        let mut input = [0; 16 * 1024];
        loop {
            let event = self.try_event(socket, &mut input)?;
            let edge = match *event.get() {
                Event::Head {
                    stream_id: seen,
                    boundary,
                    ..
                }
                | Event::Trailers {
                    stream_id: seen,
                    boundary,
                    ..
                } if seen == id => Some(boundary),
                Event::Data {
                    stream_id: seen,
                    ref data,
                    boundary,
                } if seen == id => {
                    for segment in data.chunks() {
                        body.extend_from_slice(segment);
                    }
                    Some(boundary)
                }
                _ => None,
            };
            event.discard();
            if matches!(edge, Some(Boundary::End)) {
                return Ok(body);
            }
        }
    }

    fn try_reset(
        &mut self,
        socket: &mut TcpStream,
        id: Id,
    ) -> Result<numbers::ErrorCode, ReadError> {
        let mut input = [0; 16 * 1024];
        loop {
            let event = self.try_event(socket, &mut input)?;
            let error = match *event.get() {
                Event::StreamReset {
                    stream_id: seen,
                    error,
                    ..
                } if seen == id => Some(error),
                _ => None,
            };
            event.discard();
            if let Some(error) = error {
                return Ok(error);
            }
        }
    }
}

pub struct Echo;

impl Echo {
    pub fn try_serve(
        self,
        config: Config,
        peer: impl FnOnce(&mut Connection<block::Response>, &mut TcpStream),
    ) -> Result<(), ReadError> {
        let pair = Pair::bind().map_err(ReadError::Bind)?;
        let bind = pair.addr();
        pair.run(
            move |context, listener| {
                let plan = try_plan(config, bind).map_err(SetupError::Plan)?;
                session::try_serve(
                    plan,
                    service::Route::<_, bound::Unbounded>::new(self),
                    context,
                    listener,
                )
                .map_err(SetupError::Claim)
            },
            |address| {
                let mut socket = address
                    .try_connect(Duration::from_secs(3))
                    .map_err(ReadError::Io)?;
                let mut client =
                    Connection::<block::Response>::try_new().map_err(ReadError::Config)?;
                peer(&mut client, &mut socket);
                Ok::<(), ReadError>(())
            },
        )
        .map_err(ReadError::Run)?
    }
}

impl PolicyOf for Echo {
    type Stamp = Omit;
    const POLICY: Policy = Policy::PLAIN;
}

impl Route<Self> for Echo {
    type Request = Request;
    type Kind = dispatch::Sync;
    type Stream<'d> = dispatch::Never;
    type Bound<'d> = bound::Unbounded;
}

impl<'d, 'value>
    Invoke<
        'd,
        Self,
        &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>,
        Infallible,
    > for Echo
{
    type Response<'req>
        = Output<
        [field::Entry<'req, headers::Application>; 1],
        &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>,
    >
    where
        'd: 'req,
        Self: 'req;

    fn invoke<'req, 'state, O: Source + 'req>(
        request: <Request as Schema>::View<
            'req,
            'd,
            O,
            &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>,
        >,
        _: &'state Self,
    ) -> Self::Response<'req>
    where
        'state: 'req,
        'd: 'req,
    {
        Output::new(Code::OK, [TEXT], request.body)
    }
}
