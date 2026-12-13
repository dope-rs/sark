use dope::core::dope_sys::io::reactor::event::Report;
use dope_test::harness::Executor;
use o3::{base::cell::region::Seed, buffer::resident};
use std::{cell::Cell, convert::Infallible, fmt::Debug, time::Duration};

use dope::core::BranchError;
use dope::core::driver::life::Core;
use dope::core::driver::route::KeyTag;
use dope::core::driver::schedule::clock::timer::delay;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::{self, errors};
use dope::core::executor::{
    self,
    session::{self, OBSERVE},
};
use dope::core::io::socket;
use dope::core::io::socket::Listener;
use dope::core::io::socket::option::Switch;
use dope::core::topology::lending::{
    self,
    Error::{Build, Run},
};
use dope::manifold::BuildError;
use dope::manifold::app::env::quota::{Family, PerIp};
use dope::manifold::network::listener::config::Prepared;
use dope::manifold::network::listener::{Domain, ExecutionError, Watch, conn::Id, handler};
use dope::manifold::network::wire;
use dope::manifold::timing;
use dope::net::{Listen, tcp};
use dope::runtime::random::HashState;
use dope_test::{
    harness::{
        scenario::run,
        server::{Error, Pair},
    },
    reclaim,
};
use sark_core::{
    http::field::{self, Lower, Value, metadata::block::Response},
    literal,
};
use sark_core::{
    life::{
        self,
        mode::{self, Observed},
    },
    manifold::{
        deadline::{config::Config, control},
        stream::Boundary,
    },
};
use sark_h2::{
    conn::{self, config, machine::Connection},
    server::{
        self,
        runtime::{Plan, Tasks},
        task::{Transport, timers},
    },
    stream,
};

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
    ) -> Result<Result<(), peer::Error>, BranchError<Error, run::Error<Infallible>>> {
        Pair::bind()
            .map_err(BranchError::First)?
            .check(
                move |context, listener| {
                    Self::new(config, task_cap, State::default()).try_run(
                        context,
                        listener,
                        mode::Disabled(()),
                    )
                },
                |address| {
                    let (mut socket, mut conn) =
                        Peer::try_connect(address, Duration::from_secs(3))?;
                    client(&mut Peer::new(&mut socket, &mut conn));
                    Ok(())
                },
                |outcome| std::assert_matches!(outcome, Ok(())),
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
                transport: socket::Config::for_tcp(Some(socket::Reuse::Port), None),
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

type ListenerEnd = (Result<(), ExecutionError>, Option<session::Shutdown>);

pub trait RunMode: Sized {
    type Mode: for<'d> Transport<'d, KeyTag<ROUTE>>;
    type Deadlines: for<'d> control::Policy<'d, Key, timers::Critical<'d>>;

    fn into_parts<P>(self, tasks: Tasks<P>) -> (Tasks<P, Self::Mode>, Self::Deadlines);

    fn run<'env: 'd, 'd, Q, R, T>(
        self,
        plan: Plan<KeyTag<ROUTE>, T>,
        session: &mut Core<'env, 'd, Q, R>,
        state: &State,
        task_cap: usize,
        grant: (&'d mut resident::Domain, Seed<'d, ((), ())>),
    ) -> Result<ListenerEnd, lending::Error<Install, Infallible, Q::Error>>
    where
        Q: executor::Startup,
        R: Report<Event = crate::common::Reported>,
        T: Listen<Prepared: Family>,
        (): handler::For<T::Prepared>,
    {
        let (plan, timers) = self.into_parts(plan.tasks(task_cap));
        Seed::scope(&mut (), |seed, ()| {
            let brand = seed.token();
            let fiber = sark_fiber::Config::new(task_cap);
            let mut watch = Watch::new();
            let driver = session.driver();
            let hash = HashState::new(driver, Domain::for_listener(ROUTE));
            let (pending, prepared) = plan
                .prepare_in(
                    wire::Identity,
                    hash,
                    driver,
                    grant.1.split().1.split().1.rank::<ROUTE>(),
                )
                .map_err(|cause| Build(BuildError::Create(cause)))?;
            let router = H2TaskApp::try_h2(
                brand,
                state,
                fiber,
                pending,
                prepared.binding(driver.driver_ref()),
            )
            .map_err(|cause| Build(BuildError::Factory(cause)))?
            .with_timer(timers);
            let outcome = {
                let (watch, wait) = watch.split();
                let listener = prepared
                    .build(router, watch, driver, grant.0)
                    .map_err(|cause| Build(BuildError::Create(cause)))?;
                OBSERVE.run(session, listener, Duration::from_secs(2), |app| {
                    app.drive_until((), wait)
                        .map(|exit| exit.map_continue(|_| ()))
                })
            };
            watch.finish(outcome).map_err(Run)
        })
    }
}

impl RunMode for mode::Disabled {
    type Mode = Self;
    type Deadlines = control::Disabled;

    fn into_parts<P>(self, tasks: Tasks<P>) -> (Tasks<P>, Self::Deadlines) {
        (tasks, control::Disabled)
    }
}

impl RunMode for Config {
    type Mode = mode::Disabled;
    type Deadlines = Self;

    fn into_parts<P>(self, tasks: Tasks<P>) -> (Tasks<P>, Self::Deadlines) {
        (tasks, self)
    }
}

impl<O> RunMode for mode::Observed<O>
where
    O: for<'d> life::Observer<Id<'d, KeyTag<ROUTE>>, Key>,
{
    type Mode = Self;
    type Deadlines = control::Disabled;

    fn into_parts<P>(self, tasks: Tasks<P>) -> (Tasks<P, Self>, Self::Deadlines) {
        (tasks.observe(self.into_inner()), control::Disabled)
    }
}

impl Server {
    pub fn try_log<C: executor::Build>(
        &self,
        context: C,
        listener: Listener,
        facts: &mut Vec<(&str, u64)>,
    ) -> Result<(), (Failure, Vec<String>)>
    where
        <C::Shutdown as executor::Startup>::Error: Debug,
    {
        let log = Cell::default();
        let mut causes = Vec::new();
        let mode = Observed::new(events::Log(&log, &mut causes));
        self.try_run(context, listener, mode)
            .map_err(|error| (error, causes))?;
        *facts = log.into_inner();
        Ok(())
    }

    pub fn try_run<C: executor::Build>(
        &self,
        context: C,
        listener: Listener,
        mode: impl RunMode,
    ) -> Result<(), Failure>
    where
        <C::Shutdown as executor::Startup>::Error: Debug,
    {
        let plan = self
            .try_plan(listener.local_addr())
            .map_err(Failure::Config)?
            .with_bound(listener);
        Self::try_planned(context, plan, &self.state, self.task_cap, mode)
    }

    pub fn try_planned<C: executor::Build, T: Listen<Prepared: Family>>(
        context: C,
        plan: Plan<KeyTag<ROUTE>, T>,
        state: &State,
        task_cap: usize,
        mode: impl RunMode,
    ) -> Result<(), Failure>
    where
        <C::Shutdown as executor::Startup>::Error: Debug,
        (): handler::For<T::Prepared>,
    {
        use crate::common::server::Plan;

        let layout = Needs::from_tree(&plan)
            .and_then(|needs| needs.exact::<timing::Throughput>())
            .map_err(Failure::Layout)?;
        let mut reports = Plan::reports(layout);
        let native = Executor(context, layout).try_run(&mut reports, |session, domains, seed| {
            mode.run(plan, session, state, task_cap, (domains, seed))
        });
        match native {
            Ok(Ok((Ok(()), None))) => Ok(()),
            failure => Err(Failure::Native(format!("{failure:?}"))),
        }?;
        let (invalid, timer) = state.observed();
        if invalid || timer.is_some() {
            return Err(Failure::Handler { invalid, timer });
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
        client: &mut Connection<'_, Response>,
        boundary: Boundary,
    ) -> Result<stream::Id, BranchError<field::Error, conn::Error>> {
        let fields = self.try_headers().map_err(BranchError::First)?;
        client
            .egress()
            .request(fields, boundary)
            .map_err(BranchError::Second)
    }

    pub fn try_headers(self) -> Result<[Entry<'a>; 4], field::Error> {
        Ok([
            Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"POST"))),
            Entry::pseudo(Pseudo::Scheme, literal!(Value::try_bytes(b"http"))),
            Entry::pseudo(Pseudo::Path, Value::try_bytes(self.path)?),
            Entry::pseudo(Pseudo::Authority, literal!(Value::try_bytes(b"localhost"))),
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
                literal!(Lower::try_bytes(b"content-length")),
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
                literal!(Lower::try_bytes(b"x-name")),
                Value::try_bytes(name)?,
            ),
        ])
    }
}

pub const CONNECT: [Entry<'static>; 3] = [
    Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"CONNECT"))),
    Entry::pseudo(
        Pseudo::Authority,
        literal!(Value::try_bytes(b"duplex.example:443")),
    ),
    Entry::new(
        literal!(Lower::try_bytes(b"x-duplex-header")),
        literal!(Value::try_bytes(b"retained-after-pseudo-fields")),
    ),
];

pub const EXTENDED: [Entry<'static>; 6] = [
    Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"CONNECT"))),
    Entry::pseudo(Pseudo::Protocol, literal!(Value::try_bytes(b"sark-echo"))),
    Entry::pseudo(Pseudo::Scheme, literal!(Value::try_bytes(b"http"))),
    Entry::pseudo(
        Pseudo::Authority,
        literal!(Value::try_bytes(b"duplex.example")),
    ),
    Entry::pseudo(Pseudo::Path, literal!(Value::try_bytes(b"/duplex"))),
    Entry::new(
        literal!(Lower::try_bytes(b"x-duplex-header")),
        literal!(Value::try_bytes(b"retained-after-pseudo-fields")),
    ),
];

use dope_fiber::task::storage::fixed::schedule::queue::PrepareError;
use sark_h2::server::runtime::startup;

#[derive(Debug)]
pub enum Failure {
    Config(server::ConfigError),
    Layout(errors::Claim),
    Native(String),
    Handler {
        invalid: bool,
        timer: Option<delay::Error>,
    },
    Reclaim(reclaim::Error),
    Retired(Vec<crate::common::Reported>),
}

type Install = BuildError<startup::Failure<PrepareError>>;
