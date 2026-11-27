use std::{cell::Cell, net::SocketAddr, rc::Rc, time};

use dope::core::driver;
use dope::core::driver::life::creation::Attempt;
use dope::core::driver::life::domain::Teardown;
use dope::core::driver::route::{KeyTag, table};
use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::{settings, storage};
use dope::core::driver::settings::claim::Needs;
use dope::core::io;
use dope::manifold::app::env;
use dope::manifold::client::attempt;
use dope::manifold::client::session::policy::start;
use dope::manifold::network::client;
use dope::manifold::{service, timing};
use dope::manifold::service::{health, sync};
use dope::net;
use dope::net::tcp;
use dope::manifold::network::wire::{domain, failure, open};
use dope::core::executor;
use dope::core::executor::{Build as _, session};
use dope::runtime::random::HashState;
use dope::core::topology::lending;
use dope_test::{
    fibers,
    scope::Run,
    harness::{GUARD, observe::VecCellExt as _},
};
use dope_tls::{
    tls,
    tls::{endpoint, roles},
};
use sark_client::{Ready, channel, config, config::report, session::Connector, request};
use settings::errors;

use crate::common::client::{
    runtime::{self, Failure, WaitError},
};

type Network = env::Bundle<tcp::Tcp, tls::Tls<roles::Client>, timing::Balanced>;

type Owner<'s, 'w, 'd> = client::Pool<
    'w, 'd, KeyTag<0>, MAX_CONNECTIONS,
    Connector<
        's, KeyTag<0>,
        channel::Port<'w, 'd, KeyTag<0>, tls::Tls<roles::Client>, report::Retain>,
        OpenFailures,
    >,
    sync::Preserve, SocketAddr, Network,
>;

type Handle<'app, 's, 'w, 'd> = request::Handle<
    'app, 'w, 'd,
    Connector<
        's, KeyTag<0>,
        channel::Port<'w, 'd, KeyTag<0>, tls::Tls<roles::Client>, report::Retain>,
        OpenFailures,
    >,
    KeyTag<0>, tls::Tls<roles::Client>, report::Retain,
>;

const MAX_CONNECTIONS: usize = u32::MAX as usize;

const BACKOFF: (time::Duration, time::Duration) = (
    time::Duration::from_millis(1),
    time::Duration::from_millis(10),
);

#[derive(Clone)]
pub struct OpenFailures(Rc<Cell<Vec<dope_tls::Error>>>);

impl OpenFailures {
    fn new() -> Self {
        Self(Rc::new(Cell::new(Vec::new())))
    }

    fn finish<R>(self, value: R) -> Result<R, Error<R>> {
        let failures = match Rc::try_unwrap(self.0) {
            Ok(failures) => failures.into_inner(),
            Err(shared) => {
                return Err(Error::Shared {
                    value,
                    errors: shared.take(),
                });
            }
        };
        if failures.is_empty() {
            Ok(value)
        } else {
            Err(Error::Open {
                value,
                errors: failures,
            })
        }
    }
}

impl<'w, 'd: 'w> start::Sink<'w, 'd, tls::Tls<roles::Client>, KeyTag<0>, failure::Possible>
    for OpenFailures
{
    fn fail(
        &self,
        _: attempt::Completion<'_, 'd>,
        cause: open::Error<'w, tls::Tls<roles::Client>>,
        _: &mut driver::Local<'d>,
    ) {
        self.0.push(cause.into_cause());
    }
}

#[derive(Debug)]
pub enum Build {
    Config(config::Error),
    Capacity(table::Invalid),
    Wire(net::Resource),
}

#[derive(Debug)]
pub enum Error<R> {
    Plan(config::Error),
    Claim(errors::Claim),
    Open {
        value: R,
        errors: Vec<dope_tls::Error>,
    },
    Shared {
        value: R,
        errors: Vec<dope_tls::Error>,
    },
}

pub struct Plan {
    http: channel::Plan<KeyTag<0>, tls::Tls<roles::Client>, report::Retain>,
    tls: domain::Owner<tls::Tls<roles::Client>, KeyTag<0>>,
    address: SocketAddr,
    endpoint: endpoint::Config<roles::Client>,
}

impl Plan {
    pub fn new(
        address: SocketAddr,
        config: config::Config,
        endpoint: endpoint::Config<roles::Client>,
        capacity: usize,
        timers: usize,
        target: usize,
    ) -> Result<Self, Build> {
        let http = channel::Plan::new(
            config,
            channel::Topology::new(capacity, timers).with_target(target),
        )
        .map_err(Build::Config)?;
        let capacity = Capacity::try_from(target).map_err(Build::Capacity)?;
        let tls = domain::Owner::try_new(capacity).map_err(Build::Wire)?;
        Ok(Self {
            http,
            tls,
            address,
            endpoint,
        })
    }

    pub fn enter<R, Report: io::Report>(
        self,
        run: impl for<'app, 'life, 's, 'w, 'd> FnOnce(
            Scope<'app, 'life, 's, 'w, 'd, Report>,
        ) -> R,
        report: &mut Report,
        terminal: fn(&dyn std::fmt::Debug) -> !,
    ) -> Result<R, Error<R>> {
        let Self { http, tls, address, endpoint } = self;
        let plan = http.plan(BACKOFF.0, BACKOFF.1).map_err(Error::Plan)?;
        let layout = Needs::from_tree(&(&http, &plan))
            .and_then(|needs| needs.resolve::<timing::Balanced>())
            .map_err(Error::Claim)?;
        let failures = OpenFailures::new();
        let consumer = failures.clone();
        let mut attempt = Attempt::new();
        let mut teardown = Teardown::default();
        let mut finish = session::Completion::new();
        let generation = match ().try_build(&mut attempt, layout) {
            Ok(generation) => generation,
            Err(cause) => terminal(&("client driver", cause.kind())),
        };
        let value = runtime::finish(executor::enter(
            generation,
            &mut teardown,
            storage::Value::new(tls),
            Run::new::<storage::Value<domain::Owner<tls::Tls<roles::Client>, KeyTag<0>>>, (), _, Report>(|storage, mut session| {
                let port = http.try_build(&mut session.driver())
                    .map_err(|error| lending::Error::Build(Failure::Port(error)))?;
                let hash = HashState::new(&session.driver(), health::Domain::DEFAULT);
                let snapshot = service::Snapshot::from_one(
                    service::Revision::new(1),
                    service::Endpoint::new(address, address),
                );
                let wire = match storage.pinned().get_ref().bind(endpoint) {
                    Ok(wire) => wire,
                    Err(never) => match never {},
                };
                let setup = port.bind_with(consumer);
                let pool = plan.bind(wire, hash)
                    .prepare::<_, _, sync::Preserve, _, Network, 16>(
                        setup, snapshot, &mut session.driver(),
                    )
                    .map_err(|error| lending::Error::Build(Failure::Connector(error)))?;
                let completed = match session.admit(None) {
                    Ok(session) => session.with_quiesce(pool, GUARD, |mut app| {
                        let handle = app.root_client();
                        run(Scope { app, handle })
                    }),
                    Err(failed) => {
                        drop(pool);
                        failed.complete()
                    },
                };
                completed.finish(&mut finish)
            }),
            report,
        ), terminal);
        failures.finish(value)
    }
}

/// Live HTTPS client bound to one application and TLS-storage lifetime.
pub struct Scope<'app, 'life: 'app, 's, 'w, 'd: 'life + 'w, Report: io::Report> {
    pub app: session::App<'app, 'life, 'd, Owner<'s, 'w, 'd>, Report>,
    pub handle: Handle<'app, 's, 'w, 'd>,
}

impl<'app, 'life: 'app, 's, 'w, 'd: 'life + 'w, Report: io::Report>
    Scope<'app, 'life, 's, 'w, 'd, Report>
where
    Owner<'s, 'w, 'd>: executor::raw::App<'d>,
{
    pub fn wait(&mut self) -> Result<(), WaitError> {
        let handle = self.handle;
        fibers::TEST
            .try_run(&mut self.app, handle.wait_active())
            .map_err(WaitError::Drive)?
            .map_err(WaitError::Connector)
    }
}
