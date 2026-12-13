use dope::core::driver::storage::Value;
use dope_tls::rustls;
use std::mem::MaybeUninit;
use std::{convert::Infallible, fmt::Debug, net, ops::ControlFlow, time};

use dope::{
    core::{
        BranchError,
        client::provider,
        driver::{
            route::{FrameworkTag, Identity, KeyTag, Tag, kind, table::conn},
            settings::{self, claim::Needs, errors},
        },
        executor::{Build as _, session::OBSERVE},
        io::socket::{
            self, Listener,
            option::{Buffer, Switch},
        },
        topology::lending,
    },
    manifold::{
        self,
        network::listener::{Domain, Watch, config},
        timing::interval::Interval,
    },
    net::tcp,
    runtime::{process, random::HashState},
};
use dope_test::{
    harness::{
        observe::VecCellExt as _,
        server::{self, Pair},
    },
    reclaim::{self, Reports},
};
use sark_core::life::{self, mode};
use sark_fiber::{
    Config, Throughput,
    server::{Build, Place, Serve},
};
use sark_h1::server::{listener, run, run::prepare};

use crate::common::{
    Topology,
    client::{Shutdown, tls::Keys},
    h1::retained,
    route::keep::{
        KeepAliveDispatch,
        events::{Log, Recorded},
    },
};

/// Maximum connection count shared by deterministic server scenarios.
pub const MAX_CONNECTIONS: usize = 16;

/// Listener identifier used by the HTTP test topology.
pub const HTTP_LISTENER_ID: u8 = 0;

/// Date-updater identifier used by the HTTP test topology.
pub const DATE_UPDATER_ID: u8 = 1;

/// Canonical deterministic Sark server topology.
pub struct Plan {
    bind: net::SocketAddr,
    head_timeout: time::Duration,
    buffers: Option<Buffer>,
}

#[derive(Default)]
pub struct Retained(Cell<Vec<retained::Failure>>);

impl Retained {
    pub fn serve<'a, A: Serve<retained::State<'a>, Config = Config>>(
        &'a self,
        plan: Topology,
        context: process::Shutdown<'_>,
        listener: Listener,
        capacity: usize,
    ) -> Result<(), Infallible> {
        let outcome = Plan::try_serve::<A, _>(
            plan.with_bound(listener),
            context,
            retained::State(&self.0),
            Config::new(capacity),
        );
        std::assert_matches!(outcome, Ok(()), "server claims and reclamation");
        let failures = self.0.take();
        assert!(failures.is_empty(), "retention: {failures:?}");
        Ok(())
    }
}

#[derive(Debug)]
pub enum Error {
    Prepare(BranchError<prepare::Error, errors::Claim>),
    Execute(String),
    Reclaim(reclaim::Error),
    Tls(dope_tls::Error),
    Wire(Vec<Failure>),
}

impl Plan {
    pub fn failure<B: Debug, T, E: Debug, X: Debug, Q>(
        error: provider::Failure<'_, B, T, E, X, Q>,
    ) -> String {
        format!("{:?}", error.diagnostic().cause)
    }

    pub fn try_run<O>(
        plan: Topology,
        context: process::Shutdown<'_>,
        listener: Listener,
        observer: O,
    ) -> Result<(), Error>
    where
        O: for<'d> life::Observer<Id<'d, KeyTag<HTTP_LISTENER_ID>>, u64>,
    {
        let (plan, clock, layout) = plan
            .with_bound(listener)
            .prepare()
            .map_err(Error::Prepare)?;
        let mut place = Default::default();
        let exec = context
            .try_build(layout, &mut place)
            .map_err(|cause| Error::Execute(format!("driver creation: {:?}", cause.kind())))?;
        let mut reports = Self::reports(layout);
        let result = exec.run(
            (),
            (observer, plan, clock),
            |(observer, plan, clock), _, session, domains, seed| {
                let (install, deadline) = plan.into_install(wire::Identity);
                let hash = HashState::new(session.driver(), Domain::for_listener(0));
                let prepared = install
                    .prepare(hash, session.driver(), seed.split().1.split().1.rank::<0>())
                    .map_err(manifold::BuildError::Create)
                    .map_err(Build::<Infallible>::Listener)
                    .map_err(lending::Error::Build)?;
                let binding = prepared.binding(session.driver().driver_ref());
                let app = KeepAliveDispatch::try_new(
                    &(),
                    Config::new(MAX_CONNECTIONS),
                    mode::Observed::new(observer),
                    binding,
                    deadline,
                    &clock,
                )
                .map_err(manifold::BuildError::Factory)
                .map_err(Build::Listener)
                .map_err(lending::Error::Build)?;
                let watch = Watch::new();
                let listener = prepared
                    .build(app, &watch, session.driver(), domains)
                    .map_err(manifold::BuildError::Create)
                    .map_err(Build::Listener)
                    .map_err(lending::Error::Build)?;
                let date = Interval::<KeyTag<DATE_UPDATER_ID>>::every_second(session.driver())
                    .map_err(manifold::BuildError::Create)
                    .map_err(Build::Listener)
                    .map_err(lending::Error::Build)?;
                let root = run::Root::new(listener, &clock, date);
                let outcome = OBSERVE.run(session, root, time::Duration::from_secs(2), |app| {
                    app.run(()).map(ControlFlow::Continue)
                });
                watch.finish(outcome).map_err(lending::Error::Run)
            },
            &mut reports,
        );
        let _done = provider::Failure::resolve(result, &mut MaybeUninit::uninit())
            .map_err(Self::failure)
            .map_err(Error::Execute)?;
        Shutdown.try_observe(reports).map_err(Error::Reclaim)
    }

    pub fn isolated() -> Result<(Pair, Topology), server::Error> {
        let pair = Pair::bind()?;
        let plan = Self::new(pair.addr(), time::Duration::from_secs(10)).build();
        Ok((pair, plan))
    }

    pub fn try_observe<T: Recorded>(
        plan: Topology,
        context: process::Shutdown<'_>,
        listener: Listener,
        events: &Cell<Vec<T>>,
    ) -> Result<Vec<String>, Error> {
        let audits = Cell::new(None);
        let mut faults = Vec::new();
        Self::try_run(
            plan,
            context,
            listener,
            Log(events, &audits, Cell::from_mut(&mut faults)),
        )?;
        assert_eq!(audits.get(), None);
        Ok(faults)
    }

    pub fn record<T: Recorded>(
        plan: Topology,
        context: process::Shutdown<'_>,
        listener: Listener,
        events: &mut Vec<T>,
    ) -> Result<(), Infallible> {
        let outcome = Self::try_observe(plan, context, listener, Cell::from_mut(events));
        std::assert_matches!(outcome, Ok(faults) if faults.is_empty());
        Ok(())
    }

    pub fn serve<A: Serve<(), Config = Config>>(
        plan: Topology,
        context: process::Shutdown<'_>,
        listener: Listener,
    ) -> Result<(), Infallible> {
        let bound = plan.with_bound(listener);
        let outcome = Self::try_serve::<A, _>(bound, context, (), Config::new(MAX_CONNECTIONS));
        std::assert_matches!(outcome, Ok(()), "server claims and reclamation");
        Ok(())
    }

    pub fn try_serve<A: Serve<S>, S>(
        plan: Topology,
        context: process::Shutdown<'_>,
        state: S,
        config: A::Config,
    ) -> Result<(), Error> {
        let reports = Self::try_plain::<A, S>(plan, context, state, config)?;
        Shutdown.try_observe(reports).map_err(Error::Reclaim)
    }

    pub fn try_plain<A: Serve<S>, S>(
        plan: Topology,
        context: process::Shutdown<'_>,
        state: S,
        config: A::Config,
    ) -> Result<Reports<1>, Error> {
        let mut reports = Self::try_reports(&plan)?;
        let mut place = Place::default();
        let _done = place
            .run::<A, _, _, _>(plan, context, state, config, &mut reports)
            .map_err(Self::failure)
            .map_err(Error::Execute)?;
        Ok(reports)
    }

    pub fn try_tls<A: Serve<S>, S: failure::Policy<tls::Tls<rustls::ServerConnection>>>(
        plan: Topology,
        context: process::Shutdown<'_>,
        state: S,
        config: A::Config,
        keys: Keys,
    ) -> Result<(), Error> {
        let wire = endpoint::Config::from(keys.try_server([], None).map_err(Error::Tls)?);
        let plan = A::plan(plan);
        let owner = plan
            .owner::<tls::Tls<rustls::ServerConnection>>()
            .map_err(|cause| Error::Prepare(BranchError::First(prepare::Error::Resource(cause))))?;
        let (plan, clock, layout) = plan.prepare().map_err(Error::Prepare)?;
        let mut reports = Self::reports(layout);
        let mut place = Default::default();
        let native = context
            .try_build(layout, &mut place)
            .map_err(|error| Error::Execute(format!("{:?}", error.kind())))?;
        let result = native.run(
            Value::new(owner),
            (state, config, plan, wire),
            |(state, config, plan, wire), store, core, domains, seed| {
                let wire = match store.pinned().get_ref().bind(wire) {
                    Ok(wire) => wire,
                    Err(never) => match never {},
                };
                A::run::<_, _, _, _, _, _, _, _, Infallible>(
                    &state,
                    config,
                    plan,
                    wire,
                    &clock,
                    core,
                    (domains, seed.split().1.split().1.rank::<0>()),
                )
            },
            &mut reports,
        );
        let _done = provider::Failure::resolve(result, &mut MaybeUninit::uninit())
            .map_err(Self::failure)
            .map_err(Error::Execute)?;
        Shutdown.try_observe(reports).map_err(Error::Reclaim)
    }

    /// Observes retirement against this server's resolved descriptor allocation.
    pub fn try_reports(plan: &impl settings::Resource) -> Result<Reports<1>, Error> {
        Needs::from_tree(plan)
            .and_then(|needs| needs.resolve::<Throughput>())
            .map(Self::reports)
            .map_err(|cause| Error::Prepare(BranchError::Second(cause)))
    }

    pub fn reports(layout: settings::Config) -> Reports<1> {
        Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE])
    }
    /// Defines a server bound to `bind` with the given request-head deadline.
    #[must_use]
    pub const fn new(bind: net::SocketAddr, timeout: time::Duration) -> Self {
        Self {
            bind,
            head_timeout: timeout,
            buffers: None,
        }
    }

    pub fn with_buffers(mut self, buffers: Buffer) -> Self {
        self.buffers = Some(buffers);
        self
    }

    /// Materializes wire-independent HTTP/1 listener settings.
    pub fn build(self) -> Topology {
        let mut config = listener(self.bind);
        if let Some(buffers) = self.buffers {
            config.stream.recv_buffer_size = Some(buffers);
            config.stream.send_buffer_size = Some(buffers);
        }
        listener::Config::new(config, self.head_timeout).plan()
    }
}

fn listener(bind: net::SocketAddr) -> config::Prepared<sark_fiber::Tcp> {
    config::Prepared::<sark_fiber::Tcp> {
        bind,
        connections: conn::Capacity::fixed::<MAX_CONNECTIONS>(),
        per_ip: None,
        direct_flights: MAX_CONNECTIONS.into(),
        backlog: socket::Backlog::fixed::<16>(),
        stream: tcp::StreamConfig {
            no_delay: Some(Switch::On),
            ..Default::default()
        },
        transport: socket::Config::for_tcp(Some(socket::Reuse::Port), None),
        egress: Default::default(),
    }
}

pub mod accept;

use std::cell::Cell;

use dope::manifold::network::listener::conn::Id;
use dope::manifold::network::wire;
use dope_tls::tls::{self, endpoint};
use sark_h1::server::listener::failure;
use wire::{open, terminal};

/// Test server state permitting clients to disconnect without close_notify.
pub struct State<'a>(pub &'a Cell<Vec<Failure>>);

#[derive(Debug)]
pub enum Failure {
    Open(dope_tls::Error),
    Wire {
        connection: u32,
        cause: dope_tls::Error,
        closing: Option<dope_tls::Error>,
    },
}

impl failure::Policy<tls::Tls<rustls::ServerConnection>> for State<'_> {
    fn open_failed<'w>(&self, cause: open::Error<'w, tls::Tls<rustls::ServerConnection>>)
    where
        tls::Tls<rustls::ServerConnection>: 'w,
    {
        self.0.push(Failure::Open(cause.into_cause()));
    }

    fn wire_failed<'w, 'd: 'w, ID: Identity>(
        &self,
        conn: Id<'d, ID>,
        cause: terminal::Error<'w, tls::Tls<rustls::ServerConnection>>,
    ) {
        let (cause, closing) = cause.into_parts();
        if !matches!(&cause, dope_tls::Error::Io(error) if error.kind() == std::io::ErrorKind::UnexpectedEof)
            || closing.is_some()
        {
            self.0.push(Failure::Wire {
                connection: conn.index().get(),
                cause,
                closing,
            });
        }
    }
}

pub mod peer;
