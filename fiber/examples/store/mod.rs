use std::{
    net::SocketAddr,
    num::{ParseFloatError, ParseIntError},

    str::Utf8Error,
    time::Duration,
};

use cartel_redis::{
    client::{plan, settings},
    value::{list::pair, reply},
};
use dope::core::BranchError;
use dope::core::driver::route::KeyTag;
use dope::core::driver::route::table::conn;
use dope::core::driver::life::{creation, domain as generation};
use dope::core::driver::settings::claim;
use dope::core::driver::storage;
use dope::core::platform::affinity::Cpu;
use dope::manifold::{BuildError, service};
use dope::manifold::app::env::Bundle;
use dope::net::tcp::Tcp;
use dope::manifold::network::wire::{Identity, domain};
use dope::core::executor;
use dope::runtime::process;
use dope::core::executor::{Build as _, session};
use dope::core::topology::lending;
use dope_fiber::task::storage::scope::Brand;
use sark_fiber::{Throughput, server::PrepareError};
use sark_h1::server::{date::Clock, listener, run};
use sark_http::payload::response::status;
use sark_json::{
    o3::buffer::write::Sink,
    writing::{Size, TryEncode},
};
use settings::init::Plan;

use crate::{
    DATE_UPDATER_ID, HTTP_LISTENER_ID, MAX_CONNECTIONS, REDIS_CONNECTOR_ID,
    error::{self, Error},
    input, worker,
};

pub(super) fn start<'signal>(
    signal: o3::mem::slot::Vacant<'signal, dope::core::platform::signal::Receiver>,
    label: &str,
) -> Result<(), Error<'signal, settings::Error, Setup>> {
    let input::Redis { bind, upstream } = input::Redis::try_parse().map_err(Error::Input)?;
    let server = listener::Config::<KeyTag<HTTP_LISTENER_ID>, Throughput>::tcp(
        bind,
        conn::Capacity::fixed::<MAX_CONNECTIONS>(),
        Duration::from_secs(10),
    );

    error::write(format_args!(
        "sark {label}: listening on http://{bind}, upstream redis {upstream}"
    ))
    .map_err(Error::Output)?;
    let config = config()?;
    let cpus = Cpu::current().map_err(Error::Affinity)?;
    let layout = process::Process::pinned(cpus.into_iter().take(1)).map_err(Error::Create)?;
    layout
        .run(signal, [Server {
            server,
            upstream,
            config,
        }], Server::run)
        .map_err(Error::Run)
}

pub(super) type Setup = BranchError<plan::Error, BranchError<PrepareError, worker::Error>>;

struct Server {
    server: listener::Config<KeyTag<HTTP_LISTENER_ID>, Throughput>,
    upstream: SocketAddr,
    config: settings::Config,
}

impl Server {
    fn run<'run>(
        self,
        context: process::Context<'run>,
    ) -> Result<dope::core::executor::Requested<process::Shutdown<'run>>, Setup> {
        let Self {
            server,
            upstream,
            config,
        } = self;
        let redis = plan::Plan::<REDIS_CONNECTOR_ID>::new(config);
        let snapshot = service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(upstream, upstream),
        );
        let assembly = redis
            .assemble::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
                snapshot,
                settings::DEFAULT_BACKOFF,
                Duration::from_secs(30),
                Plan::new(),
            )
            .map_err(BranchError::First)?;
        let mut output = worker::Output::default();
        let (plan, config) = (
            server.plan::<KeyTag<DATE_UPDATER_ID>>(),
            sark_fiber::Config::new(MAX_CONNECTIONS),
        );
        let clock = Clock::new()
            .map_err(PrepareError::Date)
            .map_err(BranchError::First)
            .map_err(BranchError::Second)?;
        let provider = assembly;
        let mut completion = session::Completion::new();
        let layout = claim::Needs::from_tree(&(&provider, &plan))
            .and_then(|needs| needs.apply_to(plan.config()))
            .map_err(PrepareError::Layout)
            .map_err(BranchError::First)
            .map_err(BranchError::Second)?;
        let operation = Run {
            provider, http: plan, clock, tasks: config, report: &mut completion,
        };
        let mut attempt = creation::Attempt::new();
        let mut teardown = generation::Teardown::default();
        let outcome = match context.try_build(&mut attempt, layout) {
            Ok(generation) => executor::enter(generation, &mut teardown, (), operation, &mut output)
                .map_err(BranchError::Second),
            Err(cause) => Err(BranchError::First(generation::Rejected {
                cause, operation: ((), operation),
            })),
        };
        worker::finish_run(outcome, &mut output)
            .map_err(BranchError::Second)
            .map_err(BranchError::Second)
    }
}

type Install = BranchError<
    BuildError<plan::Error>,
    BuildError<sark_h1::server::listener::bind::Error>,
>;

struct Run<'r> {
    provider: cartel_redis::client::Node<REDIS_CONNECTOR_ID, Bundle<Tcp, Identity, Throughput>>,
    http: run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, Throughput>,
    clock: Clock,
    tasks: sark_fiber::Config,
    report: &'r mut session::Completion,
}

impl<'r, Q: executor::Startup, Report: dope::core::io::Report> executor::Op<(), Q, Report> for Run<'r> {
    type Output = lending::Result<
        'r, Install, Result<executor::Requested<Q>, run::ExecutionError>, Q::Error,
    >;

    fn run<'scope, 'life, 'p, 'd>(
        self,
        _: storage::Loan<'life, 'p, 'd, ()>,
        mut session: session::Session<'scope, 'life, 'd, Q, Report>,
    ) -> Self::Output
    where
        'd: 'p,
        'p: 'life,
        'life: 'scope,
        Self: 'd,
        Q: 'd,
    {
        let Self { provider, http, clock, tasks, report } = self;
        let cartel_redis::client::Node { config, set, plan, init } = provider;
        let parser = cartel_redis::protocol::parser::storage::Storage::try_new(config.parser())
            .map_err(plan::Error::Allocation)
            .map_err(BuildError::Factory)
            .map_err(BranchError::First)
            .map_err(lending::Error::Build)?;
        let port = cartel_redis::Port::try_new(config, &parser, &mut session.driver())
            .map_err(BuildError::Factory)
            .map_err(BranchError::First)
            .map_err(lending::Error::Build)?;
        let native = port.try_bind::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
            &config, init, plan, set, &mut session.driver(),
        )
        .map_err(BuildError::Create)
        .map_err(BranchError::First)
        .map_err(lending::Error::Build)?;
        let mut watch = run::Watch::new();
        let (result, ()) = session.with_provider(report, native, |mut session| {
            let client = session.root_client();
            let completed = Brand::with(|brand| {
                let hash = dope::runtime::random::HashState::new(&session.driver(),
                    dope::manifold::network::listener::Domain::for_listener(HTTP_LISTENER_ID),
                );
                let (prepared, deadline) = match http.prepare_in(
                    domain::Local::new(Identity), &clock, hash, &mut session.driver(),
                ) {
                    Ok(prepared) => prepared,
                    Err(cause) => return session.reject(BuildError::Create(cause)),
                };
                let mut session = match session.admit(None) {
                    Ok(session) => session,
                    Err(failed) => return failed.complete(),
                };
                let mut driver = session.driver();
                let app = match crate::App::try_new::<_, Identity, KeyTag<HTTP_LISTENER_ID>, _>(
                    brand, &client, tasks, prepared.binding(driver.driver_ref()),
                    deadline, &clock,
                ) {
                    Ok(app) => app,
                    Err(cause) => return session.reject(BuildError::Factory(cause)),
                };
                let (watch, wait) = watch.split();
                let http = match prepared.build(app, watch, &mut driver) {
                    Ok(http) => http,
                    Err(cause) => return session.reject(BuildError::Create(cause)),
                };
                session.drive_until(http, wait)
            });
            (completed, ())
        });
        watch.finish(result).map_err(|cause| match cause {
            lending::Error::Build(cause) => lending::Error::Build(BranchError::Second(cause)),
            lending::Error::Run(cause) => lending::Error::Run(cause),
        })
    }
}

pub enum Failure<'s, 'app, 'd, B> {
    Utf8 { value: B, error: Utf8Error },
    Number { value: B, error: ParseFloatError },
    Nonfinite { value: B, number: f64 },
    Member(pair::TextError<pair::ScoredBulks<'s, 'app, 'd>>),
    Count { value: B, error: ParseIntError },
    EmptyUser,
    Missing,
    Reply(cartel_redis::client::ReplyError<'app, 'd, { crate::REDIS_CONNECTOR_ID }>),
}

impl<B> Failure<'_, '_, '_, B> {
    pub fn utf8(rejected: o3::mem::Rejected<B, Utf8Error>) -> Self {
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
            Self::Reply(error) => reply_message(error.kind()),
        }
    }
}

pub(super) fn reply_message(kind: reply::Kind) -> &'static [u8] {
    match kind {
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
    settings::Config::new(settings::Capacities {
        connections: 4,
        admission_waiters: 2048,
        inflight: 2048,
        request_frame_bytes: 4 * 1024,
        response_bytes: 64 * 1024 * 1024,
        response_values: 65_536,
        response_frame_bytes: 16 * 1024 * 1024,
        response_frame_values: usize::from(FRAME_VALUES),
    })
}
