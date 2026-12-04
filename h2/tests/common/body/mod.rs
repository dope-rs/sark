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
            life::creation::Cause,
            route::{KeyTag, table::conn},
            settings,
            settings::errors,
        },
        io::{socket, socket::option::Switch},
        topology::lending,
    },
    manifold::{
        self,
        app::env::quota::PerIp,
        network::listener::{self, config::Prepared},
    },
    net::tcp,
    runtime::process::failure::bus::Fault,
};
use dope_test::{
    harness::{scenario::run, server::Pair},
    reclaim,
};
use o3::buffer::{resident::bound, segments, storage::Shared};
use sark_core::manifold::{Invoke, Route, stream::Boundary};
use sark_h2::{
    ClientRole,
    conn::{
        DataBlock, Error, config,
        event::{self, Event},
        machine::{Connection, ready},
    },
    frame::{Ack, numbers},
    server::{self, Config, runtime, service, service::Request},
    stream::Id,
};
use sark_http::{
    field::{
        self,
        metadata::section::rules::{RejectPush, RetainRaw},
    },
    payload::response::{Fixed, dispatch, headers, status::Code},
    request::Source,
};

use crate::common::headers::{TEXT, entry};
use crate::common::session::{Connect, Serve};

pub mod fairness;

pub const PROBE: [u8; 8] = *b"retained";

pub const LIMITS: Config = Config {
    max_request_body_bytes: 64 << 10,
    max_request_body_chunks: 4 << 10,
    max_connection_body_bytes: 64 << 10,
    max_connection_body_chunks: 16 << 10,
    max_outbound_bytes: 64 << 10,
};

pub trait Configure {
    fn try_plan(
        self,
        bind: net::SocketAddr,
    ) -> Result<runtime::Plan<KeyTag<0>>, server::ConfigError>;

    fn try_serve<F>(
        self,
        pair: Pair,
        peer: impl FnOnce(&mut Connection<ClientRole>, &mut TcpStream),
        finish: F,
        check: impl FnOnce(Result<(), ReadError>) + Send,
    ) -> Result<Result<(), ReadError>, run::Error<Infallible>>
    where
        F: for<'e> FnOnce(
                Result<
                    Result<
                        Result<(), listener::ExecutionError>,
                        lending::Error<
                            manifold::BuildError<config::Error>,
                            Result<(), listener::ExecutionError>,
                            Fault,
                        >,
                    >,
                    Cause<'e, &'e Infallible>,
                >,
            ) + Send;
}

impl Configure for Config {
    fn try_plan(
        self,
        bind: net::SocketAddr,
    ) -> Result<runtime::Plan<KeyTag<0>>, server::ConfigError> {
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
            self,
        )
    }

    fn try_serve<F>(
        self,
        pair: Pair,
        peer: impl FnOnce(&mut Connection<ClientRole>, &mut TcpStream),
        finish: F,
        check: impl FnOnce(Result<(), ReadError>) + Send,
    ) -> Result<Result<(), ReadError>, run::Error<Infallible>>
    where
        F: for<'e> FnOnce(
                Result<
                    Result<
                        Result<(), listener::ExecutionError>,
                        lending::Error<
                            manifold::BuildError<config::Error>,
                            Result<(), listener::ExecutionError>,
                            Fault,
                        >,
                    >,
                    Cause<'e, &'e Infallible>,
                >,
            ) + Send,
    {
        let bind = pair.addr();
        pair.check(
            move |context, listener| {
                let reports = self
                    .try_plan(bind)
                    .map_err(ReadError::Plan)?
                    .try_serve(
                        service::Route::<_, bound::Unbounded>::new(Echo),
                        context,
                        listener,
                        finish,
                    )
                    .map_err(ReadError::Claim)?;
                let events = reports.into_events().map_err(ReadError::Reclaim)?;
                if events.is_empty() {
                    Ok(())
                } else {
                    Err(ReadError::Retired(events))
                }
            },
            |address| {
                let mut socket = address
                    .try_connect(Duration::from_secs(3))
                    .map_err(ReadError::Io)?;
                let mut client = Connection::<ClientRole>::try_new().map_err(ReadError::Config)?;
                peer(&mut client, &mut socket);
                Ok(())
            },
            check,
        )
    }
}

#[derive(Debug)]
pub enum ReadError {
    Field(field::Error),
    Config(config::Error),
    Plan(server::ConfigError),
    Claim(errors::Claim),
    Reclaim(reclaim::Error),
    Retired(Vec<crate::common::Reported>),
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
        ready::raw::Incoming<'a, 'd, ClientRole, RetainRaw, Shared, RejectPush, event::Retirement>,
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

impl<'d> Peer<'d> for Connection<'d, ClientRole> {
    fn try_request(
        &mut self,
        path: &[u8],
        length: &[u8],
        boundary: Boundary,
    ) -> Result<Id, ReadError> {
        let fields = [
            field::literal!(entry(b":method", b"POST")),
            field::literal!(entry(b":scheme", b"http")),
            entry(b":path", path).map_err(ReadError::Field)?,
            field::literal!(entry(b":authority", b"localhost")),
            entry(b"content-length", length).map_err(ReadError::Field)?,
        ];
        self.streams()
            .headers()
            .request(fields, boundary)
            .map_err(ReadError::Protocol)
    }

    fn try_send_all(&mut self, id: Id, bytes: &[u8], fin: bool) -> Result<(), ReadError> {
        let mut offset = 0;
        while offset < bytes.len() {
            let written = self
                .streams()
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
            let bytes = self.output().0;
            if bytes.is_empty() {
                return Ok(());
            }
            let len = bytes.len();
            socket.write_all(bytes)?;
            socket.flush()?;
            self.transfer().drain(len);
        }
    }

    fn try_event<'a>(
        &'a mut self,
        socket: &mut TcpStream,
        input: &mut [u8],
    ) -> Result<
        ready::raw::Incoming<'a, 'd, ClientRole, RetainRaw, Shared, RejectPush, event::Retirement>,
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
        match self.next() {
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
        = Fixed<
        [headers::Entry<'req>; 1],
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
        Fixed::new(Code::OK, [TEXT], request.body)
    }
}
