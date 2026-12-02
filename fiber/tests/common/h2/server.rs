use std::{convert::Infallible, time::Duration};

use dope::core::BranchError;
use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::executor;
use dope::core::executor::task::time::sleep;
use dope::core::io::socket::Listener;
use dope::core::io::socket::option::Switch;
use dope::core::io::{Reclaimed, socket};
use dope::core::topology::lending;
use dope::manifold::app::env::quota::PerIp;
use dope::manifold::network::listener::config::Prepared;
use dope::manifold::network::listener::{conn, handler};
use dope::manifold::network::wire;
use dope::manifold::timing;
use dope::net::tcp;
use dope_test::{
    harness::{scenario::run, server::Pair},
    reclaim,
};
use o3::base::cell::region::Token;
use sark_core::{deadline::config::Config, life, life::mode, manifold::stream::Boundary};
use sark_h2::{
    ClientRole,
    conn::{config, machine::Connection},
    server::{self, runtime::Plan, task::timers},
    stream,
};
use sark_http::field::{self, Lower, Value};

use crate::common::h2::{apps::*, facts::*, peer::Peer, *};

pub const CONFIG: server::Config = server::Config {
    max_request_body_bytes: 4 << 20,
    max_request_body_chunks: 4 << 10,
    max_connection_body_bytes: 8 << 20,
    max_connection_body_chunks: 16 << 10,
    max_outbound_bytes: 64 << 10,
};

pub fn check(
    config: server::Config,
    task_cap: usize,
    client: impl FnOnce(&mut Peer<'_, '_>),
) -> Result<(), run::Error<Infallible>> {
    Pair::bind().expect("H2 harness").run(
        move |context, listener| {
            Server::new(config, task_cap, State::default())
                .try_run(context, listener, mode::Disabled)
                .expect("H2 setup");
            Ok(())
        },
        |address| {
            let (mut socket, mut connection) = Peer::connect(address);
            client(&mut Peer::new(&mut socket, &mut connection));
        },
    )
}

pub struct Server {
    config: server::Config,
    protocol: Option<config::Config>,
    task_cap: usize,
    lifetime: Option<handler::Lifetime>,
    pub state: State,
}

impl Server {
    pub const fn new(config: server::Config, task_cap: usize, state: State) -> Self {
        Self {
            config,
            protocol: None,
            task_cap,
            lifetime: None,
            state,
        }
    }

    pub const fn with_life(mut self, lifetime: handler::Lifetime) -> Self {
        self.lifetime = Some(lifetime);
        self
    }

    pub const fn with_config(mut self, protocol: config::Config) -> Self {
        self.protocol = Some(protocol);
        self
    }

    pub fn try_plan(&self, bind: SocketAddr) -> Result<Plan<KeyTag<ROUTE>>, server::ConfigError> {
        use dope::core::driver::route::table::conn;
        let plan = Plan::new(
            Prepared {
                bind,
                connections: conn::Capacity::fixed::<8>(),
                per_ip: Some(PerIp::fixed::<8>()),
                direct_flights: Default::default(),
                backlog: socket::Backlog::fixed::<32>(),
                stream: tcp::StreamConfig {
                    no_delay: Some(Switch::On),
                    ..Default::default()
                },
                transport: tcp::Config::for_tcp(Some(socket::Reuse::Port), None),
                egress: Default::default(),
            },
            settings::Receive::fixed::<64, { 32 << 10 }>(),
            self.config,
        )?;
        let plan = match self.protocol {
            Some(protocol) => plan.with_config(protocol),
            None => plan,
        };
        Ok(match self.lifetime {
            Some(lifetime) => plan.with_life(lifetime),
            None => plan,
        })
    }
}

pub trait RunMode {
    fn run<'env: 'd, 'd, Q: executor::Startup, Report: dope::core::io::Report>(
        self,
        plan: Plan<KeyTag<ROUTE>>,
        session: &mut dope::core::driver::life::Core<'env, 'd, Q, Report>,
        state: &State,
        task_cap: usize,
    ) -> lending::Result<
        Install,
        Result<(), dope::manifold::network::listener::ExecutionError>,
        Q::Error,
    >;
}

impl RunMode for mode::Disabled {
    fn run<'env: 'd, 'd, Q: executor::Startup, Report: dope::core::io::Report>(
        self,
        plan: Plan<KeyTag<ROUTE>>,
        session: &mut dope::core::driver::life::Core<'env, 'd, Q, Report>,
        state: &State,
        task_cap: usize,
    ) -> lending::Result<
        Install,
        Result<(), dope::manifold::network::listener::ExecutionError>,
        Q::Error,
    > {
        let mode::Disabled = self;
        Token::scope(|brand| {
            let fiber = sark_fiber::Config::new(task_cap);
            let wire = wire::Identity;
            {
                let mut watch = dope::manifold::network::listener::Watch::new();
                let hash = dope::runtime::random::HashState::new(
                    &session.driver(),
                    dope::manifold::network::listener::Domain::for_listener(ROUTE),
                );
                let prepared = plan
                    .tasks(task_cap)
                    .prepare_in::<wire::Identity, _, _, _, _>(wire, hash, &mut session.driver())
                    .map_err(|cause| {
                        lending::Error::Build(BranchError::Second(manifold::BuildError::Create(
                            cause,
                        )))
                    })?;
                let prepared = prepared
                    .try_configure(timers::Disabled, ())
                    .map_err(|cause| {
                        lending::Error::Build(BranchError::Second(manifold::BuildError::Factory(
                            Failure::Protocol(cause),
                        )))
                    })?;
                let router = H2TaskApp::try_h2::<wire::Identity, KeyTag<ROUTE>>(
                    brand,
                    state,
                    fiber,
                    prepared.binding(session.driver().driver_ref()),
                )
                .map_err(|cause| lending::Error::Build(BranchError::First(cause)))?;
                state.layout.set(Some(router.layout()));
                let completed = {
                    let (watch, wait) = watch.split();
                    let listener = prepared
                        .build(router, watch, &mut session.driver())
                        .map_err(|cause| lending::Error::Build(BranchError::Second(cause)))?;
                    session.with_quiesce(listener, Duration::from_secs(2), |app| {
                        app.drive_until(wait).map(|exit| exit.map_continue(|_| ()))
                    })
                };
                watch.finish(completed).map_err(lending::Error::Run)
            }
        })
    }
}

impl RunMode for Config {
    fn run<'env: 'd, 'd, Q: executor::Startup, Report: dope::core::io::Report>(
        self,
        plan: Plan<KeyTag<ROUTE>>,
        session: &mut dope::core::driver::life::Core<'env, 'd, Q, Report>,
        state: &State,
        task_cap: usize,
    ) -> lending::Result<
        Install,
        Result<(), dope::manifold::network::listener::ExecutionError>,
        Q::Error,
    > {
        Token::scope(|brand| {
            let fiber = sark_fiber::Config::new(task_cap);
            let wire = wire::Identity;
            {
                let mut watch = dope::manifold::network::listener::Watch::new();
                let hash = dope::runtime::random::HashState::new(
                    &session.driver(),
                    dope::manifold::network::listener::Domain::for_listener(ROUTE),
                );
                let prepared = plan
                    .tasks(task_cap)
                    .prepare_in::<wire::Identity, _, _, _, _>(wire, hash, &mut session.driver())
                    .map_err(|cause| {
                        lending::Error::Build(BranchError::Second(manifold::BuildError::Create(
                            cause,
                        )))
                    })?;
                let prepared = prepared.try_configure(self, ()).map_err(|cause| {
                    lending::Error::Build(BranchError::Second(manifold::BuildError::Factory(
                        Failure::Protocol(cause),
                    )))
                })?;
                let router = H2TaskApp::try_h2::<wire::Identity, KeyTag<ROUTE>>(
                    brand,
                    state,
                    fiber,
                    prepared.binding(session.driver().driver_ref()),
                )
                .map_err(|cause| lending::Error::Build(BranchError::First(cause)))?;
                state.layout.set(Some(router.layout()));
                let completed = {
                    let (watch, wait) = watch.split();
                    let listener = prepared
                        .build(router, watch, &mut session.driver())
                        .map_err(|cause| lending::Error::Build(BranchError::Second(cause)))?;
                    session.with_quiesce(listener, Duration::from_secs(2), |app| {
                        app.drive_until(wait).map(|exit| exit.map_continue(|_| ()))
                    })
                };
                watch.finish(completed).map_err(lending::Error::Run)
            }
        })
    }
}

impl<O> RunMode for mode::Observed<O>
where
    O: for<'d> life::Observer<conn::Id<'d, KeyTag<ROUTE>>, stream::Key>,
{
    fn run<'env: 'd, 'd, Q: executor::Startup, Report: dope::core::io::Report>(
        self,
        plan: Plan<KeyTag<ROUTE>>,
        session: &mut dope::core::driver::life::Core<'env, 'd, Q, Report>,
        state: &State,
        task_cap: usize,
    ) -> lending::Result<
        Install,
        Result<(), dope::manifold::network::listener::ExecutionError>,
        Q::Error,
    > {
        Token::scope(|brand| {
            let fiber = sark_fiber::Config::new(task_cap);
            let wire = wire::Identity;
            {
                let mut watch = dope::manifold::network::listener::Watch::new();
                let hash = dope::runtime::random::HashState::new(
                    &session.driver(),
                    dope::manifold::network::listener::Domain::for_listener(ROUTE),
                );
                let prepared = plan
                    .tasks(task_cap)
                    .observe(self.into_inner())
                    .prepare_in::<wire::Identity, _, _, _, _>(wire, hash, &mut session.driver())
                    .map_err(|cause| {
                        lending::Error::Build(BranchError::Second(manifold::BuildError::Create(
                            cause,
                        )))
                    })?;
                let prepared = prepared
                    .try_configure(timers::Disabled, ())
                    .map_err(|cause| {
                        lending::Error::Build(BranchError::Second(manifold::BuildError::Factory(
                            Failure::Protocol(cause),
                        )))
                    })?;
                let router = H2TaskApp::try_h2::<wire::Identity, KeyTag<ROUTE>>(
                    brand,
                    state,
                    fiber,
                    prepared.binding(session.driver().driver_ref()),
                )
                .map_err(|cause| lending::Error::Build(BranchError::First(cause)))?;
                state.layout.set(Some(router.layout()));
                let completed = {
                    let (watch, wait) = watch.split();
                    let listener = prepared
                        .build(router, watch, &mut session.driver())
                        .map_err(|cause| lending::Error::Build(BranchError::Second(cause)))?;
                    session.with_quiesce(listener, Duration::from_secs(2), |app| {
                        app.drive_until(wait).map(|exit| exit.map_continue(|_| ()))
                    })
                };
                watch.finish(completed).map_err(lending::Error::Run)
            }
        })
    }
}

impl Server {
    pub fn try_run(
        &self,
        context: impl executor::Build<Shutdown: executor::Startup<Error: std::fmt::Debug>>,
        listener: Listener,
        mode: impl RunMode,
    ) -> Result<(), Error> {
        let plan = self
            .try_plan(listener.local_addr())
            .map_err(Error::Config)?
            .with_bound(listener);
        let layout = Needs::from_tree(&plan)
            .and_then(|needs| needs.exact::<timing::Throughput>())
            .map_err(Error::Layout)?;
        let Self {
            state, task_cap, ..
        } = self;
        let mut reports =
            reclaim::Reports::<1>::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let generation = executor::Build::try_build(context, layout);
        generation
            .as_ref()
            .map_err(|cause| cause.kind())
            .expect("driver creation");
        let generation = generation.ok().expect("checked driver creation");
        {
            let result = generation.run(
                (),
                (),
                |(), _, session| mode.run(plan, session, state, *task_cap),
                &mut reports,
            );
            result
                .as_ref()
                .map_err(|error| error.cause())
                .expect("H2 entry")
                .as_ref()
                .expect("H2 execution")
                .as_ref()
                .expect("H2 drive");
        };
        let (invalid, timer, layout) = state.observed();
        if invalid || timer.is_some() || layout != Some(DUPLEX_LAYOUT) {
            return Err(Error::Handler {
                invalid,
                timer,
                layout,
            });
        }
        let events = reports.into_events().map_err(Error::Reclaim)?;
        if !events.is_empty() {
            return Err(Error::Retired(events));
        }
        Ok(())
    }
}

pub struct Request<'a> {
    path: &'a [u8],
}

impl<'a> Request<'a> {
    pub const fn new(path: &'a [u8]) -> Self {
        Self { path }
    }

    pub fn try_start(
        self,
        client: &mut Connection<'_, ClientRole>,
        boundary: Boundary,
    ) -> Result<stream::Id, BranchError<field::Error, sark_h2::conn::Error>> {
        let fields = self.try_headers().map_err(BranchError::First)?;
        client
            .streams()
            .headers()
            .request(fields, boundary)
            .map_err(BranchError::Second)
    }

    pub fn try_headers(self) -> Result<[Entry<'a>; 4], field::Error> {
        Ok([
            Entry::pseudo(Pseudo::Method, field::literal!(Value::try_bytes(b"POST"))),
            Entry::pseudo(Pseudo::Scheme, field::literal!(Value::try_bytes(b"http"))),
            Entry::pseudo(Pseudo::Path, Value::try_bytes(self.path)?),
            Entry::pseudo(
                Pseudo::Authority,
                field::literal!(Value::try_bytes(b"localhost")),
            ),
        ])
    }

    pub fn try_length(self, length: &'a [u8]) -> Result<[Entry<'a>; 5], field::Error> {
        let [method, scheme, path, host] = self.try_headers()?;
        Ok([
            method,
            scheme,
            path,
            host,
            Entry::new(
                field::literal!(Lower::try_bytes(b"content-length")),
                Value::try_bytes(length)?,
            ),
        ])
    }

    pub fn try_named(self, name: &'a [u8]) -> Result<[Entry<'a>; 5], field::Error> {
        let [method, scheme, path, host] = self.try_headers()?;
        Ok([
            method,
            scheme,
            path,
            host,
            Entry::new(
                field::literal!(Lower::try_bytes(b"x-name")),
                Value::try_bytes(name)?,
            ),
        ])
    }
}

pub const CONNECT: [Entry<'static>; 3] = [
    Entry::pseudo(
        Pseudo::Method,
        field::literal!(Value::try_bytes(b"CONNECT")),
    ),
    Entry::pseudo(
        Pseudo::Authority,
        field::literal!(Value::try_bytes(b"duplex.example:443")),
    ),
    Entry::new(
        field::literal!(Lower::try_bytes(b"x-duplex-header")),
        field::literal!(Value::try_bytes(b"retained-after-pseudo-fields")),
    ),
];

pub const EXTENDED: [Entry<'static>; 6] = [
    Entry::pseudo(
        Pseudo::Method,
        field::literal!(Value::try_bytes(b"CONNECT")),
    ),
    Entry::pseudo(
        Pseudo::Protocol,
        field::literal!(Value::try_bytes(b"sark-echo")),
    ),
    Entry::pseudo(Pseudo::Scheme, field::literal!(Value::try_bytes(b"http"))),
    Entry::pseudo(
        Pseudo::Authority,
        field::literal!(Value::try_bytes(b"duplex.example")),
    ),
    Entry::pseudo(Pseudo::Path, field::literal!(Value::try_bytes(b"/duplex"))),
    Entry::new(
        field::literal!(Lower::try_bytes(b"x-duplex-header")),
        field::literal!(Value::try_bytes(b"retained-after-pseudo-fields")),
    ),
];

use dope::core::executor::task::storage::fixed::schedule::queue::PrepareError;
use dope::{core::driver::settings::errors, manifold};
use sark_h2::server::runtime::startup::Failure;

#[derive(Debug)]
pub enum Error {
    Config(server::ConfigError),
    Layout(errors::Claim),
    Handler {
        invalid: bool,
        timer: Option<sleep::Error>,
        layout: Option<(usize, usize)>,
    },
    Reclaim(reclaim::Error),
    Retired(Vec<Reclaimed>),
}

type Install = BranchError<PrepareError, manifold::BuildError<Failure<Infallible>>>;
