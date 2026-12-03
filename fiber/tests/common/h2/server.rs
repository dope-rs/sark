use std::{convert::Infallible, time::Duration};

use dope::core::BranchError;
use dope::core::driver::life::{Core, creation};
use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::{self, errors};
use dope::core::executor::task::time::sleep;
use dope::core::executor::{self, session::Session};
use dope::core::io::socket::Listener;
use dope::core::io::socket::option::Switch;
use dope::core::io::{Reclaimed, Report, socket};
use dope::core::topology::lending::{
    self,
    Error::{Build, Run},
};
use dope::manifold::BuildError;
use dope::manifold::app::env::quota::PerIp;
use dope::manifold::network::listener::config::Prepared;
use dope::manifold::network::listener::{Domain, ExecutionError, Watch, conn::Id, handler};
use dope::manifold::network::wire;
use dope::manifold::timing;
use dope::net::tcp;
use dope::runtime::process::failure::bus;
use dope::runtime::random::HashState;
use dope_test::{
    harness::{
        scenario::run,
        server::{Error, Pair},
    },
    reclaim,
};
use o3::base::cell::region::Token;
use sark_core::{deadline::config::Config, life, life::mode, manifold::stream::Boundary};
use sark_h2::{
    ClientRole,
    conn::{self, config, machine::Connection},
    server::{
        self,
        runtime::{Plan, Tasks},
        task::{Transport, timers},
    },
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

pub struct Server {
    config: server::Config,
    protocol: Option<config::Config>,
    task_cap: usize,
    lifetime: Option<handler::Lifetime>,
    pub state: State,
}

impl Server {
    pub fn check(
        config: server::Config,
        task_cap: usize,
        client: impl FnOnce(&mut Peer<'_, '_>),
        finish: impl for<'cause> FnOnce(
            Result<
                lending::Result<Install, Result<(), ExecutionError>, bus::Fault>,
                creation::Cause<'cause, &'cause Infallible>,
            >,
        ) + Send,
        checked: impl FnOnce(Result<(), Failure>) + Send,
    ) -> Result<Result<(), peer::Error>, BranchError<Error, run::Error<Infallible>>> {
        Pair::bind()
            .map_err(BranchError::First)?
            .check(
                move |context, listener| {
                    Self::new(config, task_cap, State::default()).try_run(
                        context,
                        listener,
                        mode::Disabled,
                        finish,
                    )
                },
                |address| {
                    let (mut socket, mut conn) =
                        Peer::try_connect(address, Duration::from_secs(3))?;
                    client(&mut Peer::new(&mut socket, &mut conn));
                    Ok(())
                },
                checked,
            )
            .map_err(BranchError::Second)
    }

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

pub trait RunMode: Sized {
    type Mode: for<'d> Transport<'d, KeyTag<ROUTE>>;
    type Deadlines: for<'d> timers::Policy<'d>;

    fn into_parts(
        self,
        plan: Plan<KeyTag<ROUTE>>,
        limit: usize,
    ) -> (Tasks<KeyTag<ROUTE>, Self::Mode>, Self::Deadlines);

    fn run<'env: 'd, 'd, Q: executor::Startup, R: Report>(
        self,
        plan: Plan<KeyTag<ROUTE>>,
        session: &mut Core<'env, 'd, Q, R>,
        state: &State,
        task_cap: usize,
    ) -> lending::Result<Install, Result<(), ExecutionError>, Q::Error> {
        let (plan, timers) = self.into_parts(plan, task_cap);
        Token::scope(|brand| {
            let fiber = sark_fiber::Config::new(task_cap);
            let mut watch = Watch::new();
            let hash = HashState::new(&session.driver(), Domain::for_listener(ROUTE));
            let prepared = plan
                .prepare_in::<wire::Identity, _, _, _, _>(
                    wire::Identity,
                    hash,
                    &mut session.driver(),
                )
                .map_err(|cause| Build(BranchError::Second(BuildError::Create(cause))))?;
            let prepared = prepared.try_config(timers, ()).map_err(|cause| {
                Build(BranchError::Second(BuildError::Factory(Protocol(cause))))
            })?;
            let router = H2TaskApp::try_h2::<wire::Identity, KeyTag<ROUTE>>(
                brand,
                state,
                fiber,
                prepared.binding(session.driver().driver_ref()),
            )
            .map_err(|cause| Build(BranchError::First(cause)))?;
            state.layout.set(Some(router.layout()));
            let outcome = {
                let (watch, wait) = watch.split();
                let listener = prepared
                    .build(router, watch, &mut session.driver())
                    .map_err(|cause| Build(BranchError::Second(cause)))?;
                Session::run_for(session, listener, Duration::from_secs(2), |app| {
                    app.drive_until(wait).map(|exit| exit.map_continue(|_| ()))
                })
            };
            watch.finish(outcome).map_err(Run)
        })
    }
}

impl RunMode for mode::Disabled {
    type Mode = Self;
    type Deadlines = timers::Disabled;

    fn into_parts(
        self,
        plan: Plan<KeyTag<ROUTE>>,
        limit: usize,
    ) -> (Tasks<KeyTag<ROUTE>>, Self::Deadlines) {
        (plan.tasks(limit), timers::Disabled)
    }
}

impl RunMode for Config {
    type Mode = mode::Disabled;
    type Deadlines = Self;

    fn into_parts(
        self,
        plan: Plan<KeyTag<ROUTE>>,
        limit: usize,
    ) -> (Tasks<KeyTag<ROUTE>>, Self::Deadlines) {
        (plan.tasks(limit), self)
    }
}

impl<O> RunMode for mode::Observed<O>
where
    O: for<'d> life::Observer<Id<'d, KeyTag<ROUTE>>, stream::Key>,
{
    type Mode = Self;
    type Deadlines = timers::Disabled;

    fn into_parts(
        self,
        plan: Plan<KeyTag<ROUTE>>,
        limit: usize,
    ) -> (Tasks<KeyTag<ROUTE>, Self>, Self::Deadlines) {
        (
            plan.tasks(limit).observe(self.into_inner()),
            timers::Disabled,
        )
    }
}

impl Server {
    pub fn try_run<C: executor::Build>(
        &self,
        context: C,
        listener: Listener,
        mode: impl RunMode,
        finish: impl for<'cause> FnOnce(
            Result<
                lending::Result<
                    Install,
                    Result<(), ExecutionError>,
                    <C::Shutdown as executor::Startup>::Error,
                >,
                creation::Cause<'cause, &'cause Infallible>,
            >,
        ),
    ) -> Result<(), Failure> {
        let plan = self
            .try_plan(listener.local_addr())
            .map_err(Failure::Config)?
            .with_bound(listener);
        let layout = Needs::from_tree(&plan)
            .and_then(|needs| needs.exact::<timing::Throughput>())
            .map_err(Failure::Layout)?;
        let Self {
            state, task_cap, ..
        } = self;
        let mut reports =
            reclaim::Reports::<1>::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        context.run(
            layout,
            (),
            (),
            &mut reports,
            |(), _, session| mode.run(plan, session, state, *task_cap),
            finish,
        );
        let (invalid, timer, layout) = state.observed();
        if invalid || timer.is_some() || layout != Some(DUPLEX_LAYOUT) {
            return Err(Failure::Handler {
                invalid,
                timer,
                layout,
            });
        }
        let events = reports.into_events().map_err(Failure::Reclaim)?;
        if !events.is_empty() {
            return Err(Failure::Retired(events));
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
    ) -> Result<stream::Id, BranchError<field::Error, conn::Error>> {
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
use sark_h2::server::runtime::startup::{self, Failure::Protocol};

#[derive(Debug)]
pub enum Failure {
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

type Install = BranchError<PrepareError, BuildError<startup::Failure<Infallible>>>;
