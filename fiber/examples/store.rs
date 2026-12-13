use std::{
    cell::Cell,
    io,
    mem::MaybeUninit,
    net::SocketAddr,
    num::{ParseFloatError, ParseIntError},
    str::Utf8Error,
    time::Duration,
};

use cartel_redis::protocol::parser::frame::Plan;
use cartel_redis::{
    Bytes,
    client::{self, plan, settings},
    protocol::parser::frame,
    value::reply,
};
use dope::core::driver::route::KeyTag;
use dope::core::driver::route::table::conn;
use dope::core::platform::affinity::Cpu;
use dope::core::{BranchError, client::provider, executor};
use dope::manifold::service;
use dope::runtime::process;
use o3::mem::Rejected;
use sark_core::{
    http::payload::response::status,
    json::writing::{Size, TryEncode},
    o3::buffer::write::Sink,
};
use sark_fiber::{Throughput, run::Log, server::Place};
use sark_h1::server::listener;

use crate::{
    DATE_UPDATER_ID, HTTP_LISTENER_ID, MAX_CONNECTIONS, REDIS_CONNECTOR_ID, error::Error, input,
};

type Setup = BranchError<plan::Error, BranchError<Option<io::Error>, io::Error>>;

pub(super) fn start(label: &str) -> Result<(), Error<settings::Error, Setup>> {
    let input::Redis {
        listener: input::Listener { bind },
        upstream,
    } = input::Redis::try_parse().map_err(Error::Input)?;
    let server = listener::Config::<KeyTag<HTTP_LISTENER_ID>, Throughput>::tcp(
        bind,
        conn::Capacity::fixed::<MAX_CONNECTIONS>(),
        Duration::from_secs(10),
    );

    Log::try_write(format_args!(
        "sark {label}: listening on http://{bind}, upstream redis {upstream}"
    ))
    .map_err(Error::Output)?;
    let config = config()?;
    let cpus = Cpu::current().map_err(Error::Affinity)?;
    let layout = process::Runtime::pinned(cpus.into_iter().take(1)).map_err(Error::Create)?;
    layout
        .run(
            [Server {
                server,
                upstream,
                config,
            }],
            Server::run,
        )
        .map_err(Error::Run)
}

struct Server {
    server: listener::Config<KeyTag<HTTP_LISTENER_ID>, Throughput>,
    upstream: SocketAddr,
    config: settings::Config,
}

impl Server {
    fn run<'run>(
        self,
        context: process::Context<'run>,
    ) -> Result<executor::Requested<process::Shutdown<'run>>, Setup> {
        let Self {
            server,
            upstream,
            config,
        } = self;
        let snapshot = service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(upstream, upstream),
        );
        let assembly = client::Node::<REDIS_CONNECTOR_ID, _, _>::new(
            config,
            snapshot,
            settings::DEFAULT_BACKOFF,
            Duration::from_secs(30),
            Plan::new(),
        )
        .map_err(BranchError::First)?;
        let plan = server.plan::<KeyTag<DATE_UPDATER_ID>>();
        let mut place = Default::default();
        let mut close = MaybeUninit::uninit();
        let mut failure = None;
        let errors = Cell::new(None);
        let mut output = Log(&errors);
        let result = crate::provider::prepare(&plan, &assembly, context, &mut place).and_then(
            |(clock, native)| {
                let result = native.run(
                    (),
                    (plan, assembly),
                    |(plan, assembly), _storage, core, (source, input): &mut (_, _), root| {
                        let (routes, listener) = root.split().1.split();
                        let (_, client) = routes.split().0.split();
                        let result = crate::App::serve(
                            plan,
                            assembly,
                            sark_fiber::Config::new(MAX_CONNECTIONS),
                            &clock,
                            core,
                            (source, client.rank::<REDIS_CONNECTOR_ID>()),
                            (input, listener.rank::<HTTP_LISTENER_ID>()),
                        );
                        Place::retain(result, &mut failure)
                    },
                    &mut output,
                );
                provider::Failure::resolve(result, &mut close)
            },
        );
        output.resolve(result).map_err(BranchError::Second)
    }
}

pub enum Failure<'s, 'app, 'd, B> {
    Utf8 { value: B, error: Utf8Error },
    Number { value: B, error: ParseFloatError },
    Nonfinite { value: B, number: f64 },
    Member(Rejected<frame::Groups<'s, 'app, 'd, 2, frame::Scored>, (usize, Utf8Error)>),
    Count { value: B, error: ParseIntError },
    EmptyUser,
    Missing,
    Reply(reply::Failure<cartel_redis::Error<'d, REDIS_CONNECTOR_ID>, Bytes<'app, 'd>>),
}

impl<B> Failure<'_, '_, '_, B> {
    pub fn utf8(rejected: Rejected<B, Utf8Error>) -> Self {
        let (value, error) = rejected.into_parts();
        Self::Utf8 { value, error }
    }

    pub fn status(&self) -> status::Code {
        match self {
            Self::Utf8 { .. }
            | Self::Number { .. }
            | Self::Nonfinite { .. }
            | Self::Count { .. }
            | Self::EmptyUser => status::Code::BAD_REQUEST,
            Self::Missing => status::Code::NOT_FOUND,
            Self::Member(_) | Self::Reply(_) => status::Code::BAD_GATEWAY,
        }
    }

    /// Fixed ASCII wire text without JSON escapes.
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Utf8 { .. } | Self::Number { .. } | Self::Nonfinite { .. } => {
                b"user must be non-empty and value must be finite"
            }
            Self::Member(_) => b"redis member must be valid UTF-8",
            Self::Count { .. } => b"n must be an integer",
            Self::EmptyUser => b"user must be non-empty",
            Self::Missing => b"not found",
            Self::Reply(error) => reply_message(error),
        }
    }
}

pub(super) fn reply_message<'a, 'd>(
    error: &'a reply::Failure<cartel_redis::Error<'d, REDIS_CONNECTOR_ID>, Bytes<'_, 'd>>,
) -> &'a [u8] {
    match error.kind() {
        reply::Kind::Control => b"redis control failure",
        reply::Kind::Server => b"redis server failure",
        reply::Kind::Number => b"redis number failure",
        reply::Kind::Decode => b"redis decode failure",
    }
}

impl<B> Size for Failure<'_, '_, '_, B> {
    fn json_size(&self) -> usize {
        self.bytes().len() + 2
    }
}

impl<B> TryEncode for Failure<'_, '_, '_, B> {
    fn try_write<W: Sink>(&self, writer: &mut W) -> Result<(), W::Error> {
        writer.write_slice(b"\"")?;
        writer.write_slice(self.bytes())?;
        writer.write_slice(b"\"")
    }
}

pub(super) const FRAME_VALUES: u16 = 16_384;

fn config() -> Result<settings::Config, settings::Error> {
    settings::Builder::new(settings::Capacities {
        connections: 4,
        admission_waiters: 2048,
        inflight: 2048,
        request_frame_bytes: 4 * 1024,
        response_bytes: 64 * 1024 * 1024,
        response_values: 65_536,
        response_frame_bytes: 16 * 1024 * 1024,
        response_frame_values: usize::from(FRAME_VALUES),
    })
    .build()
}
