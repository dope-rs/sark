use dope::core::dope_sys::io::reactor::event;
use dope_tls::rustls;
use std::{cell::Cell, convert::Infallible, mem::MaybeUninit, net::SocketAddr, rc::Rc, time};

use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::route::{KeyTag, table};
use dope::core::driver::storage;
use dope::core::executor;
use dope::core::executor::session::{self, OBSERVE};
use dope::core::{client::provider, driver};

use dope::core::topology::lending;
use dope::manifold::app::env;
use dope::manifold::client::attempt;
use dope::manifold::client::conn::engine::Machine;
use dope::manifold::network::wire::{domain, failure, open};
use dope::manifold::service::bindings::failures::start;
use dope::manifold::service::{bindings::failures, discover, health, sync};
use dope::manifold::{service, timing};
use dope::net;
use dope::net::tcp;
use dope::runtime::random::HashState;
use dope_test::{
    fibers,
    harness::{GUARD, observe::VecCellExt as _},
};
use dope_tls::{tls, tls::endpoint};
use sark_client::{Ready, channel, config, config::report, session::Connector};

use crate::common::client::runtime::{Failure, Handle, MAX_CONNECTIONS, WaitError};
use crate::common::server;

type Network = env::Bundle<tcp::Tcp, tls::Tls<rustls::ClientConnection>, timing::Balanced>;
type Provider<'s, 'w, 'd> = Connector<
    's,
    KeyTag<0>,
    channel::Port<'w, 'd, KeyTag<0>, tls::Tls<rustls::ClientConnection>, report::Retain>,
    OpenFailures,
>;

type Owner<'s, 'w, 'd> = Machine<
    'w,
    'd,
    KeyTag<0>,
    Provider<'s, 'w, 'd>,
    service::Pool<
        'd,
        KeyTag<0>,
        tcp::Tcp,
        sync::Preserve,
        SocketAddr,
        16,
        discover::Silent<MAX_CONNECTIONS>,
    >,
    Network,
>;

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

impl<'w, 'd: 'w>
    start::Sink<'w, 'd, tls::Tls<rustls::ClientConnection>, KeyTag<0>, failure::Possible>
    for OpenFailures
{
    fn fail(
        &self,
        _: attempt::Completion<'_, 'd>,
        cause: open::Error<'w, tls::Tls<rustls::ClientConnection>>,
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
    Config(config::Error),
    Execution(String),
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
    http: channel::Plan<KeyTag<0>, tls::Tls<rustls::ClientConnection>, report::Retain>,
    tls: domain::Owner<tls::Tls<rustls::ClientConnection>, KeyTag<0>>,
    address: SocketAddr,
    endpoint: endpoint::Config<rustls::ClientConnection>,
}

impl Plan {
    pub fn new(
        address: SocketAddr,
        config: config::Config,
        endpoint: endpoint::Config<rustls::ClientConnection>,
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

    pub fn enter<R, Report: event::Report<Event = crate::common::Reported>>(
        self,
        run: impl for<'borrow, 'app, 'env, 's, 'w, 'd> FnOnce(
            Scope<'borrow, 'app, 'env, 's, 'w, 'd, Report>,
        ) -> R,
        report: &mut Report,
    ) -> Result<R, Error<R>> {
        let Self {
            http,
            tls,
            address,
            endpoint,
        } = self;
        let (plan, layout) = super::topology(&http, BACKOFF).map_err(Error::Config)?;
        let failures = OpenFailures::new();
        let consumer = failures.clone();
        let mut place = Default::default();
        let native = super::executor((), layout, &mut place).map_err(Error::Execution)?;
        let result = native.run(
            storage::Value::new(tls),
            (http, address, endpoint, plan, consumer, run),
            |(http, address, endpoint, plan, consumer, run),
             storage,
             core,
             (domain, inner): &mut (_, _),
             root| {
                let (outer, routes) = root.split();
                let (origin, leaf) = routes.split().1.rank::<0>().split();
                let mut place = MaybeUninit::uninit();
                let port = http
                    .try_build(core.driver(), &mut place, outer, domain)
                    .map_err(|error| lending::Error::Build(Failure::Port(error)))?;
                let hash = HashState::new(core.driver(), health::Domain::DEFAULT);
                let snapshot = service::Snapshot::from_one(
                    service::Revision::new(1),
                    service::Endpoint::new(address, address),
                );
                let wire = match storage.pinned().get_ref().bind(endpoint) {
                    Ok(wire) => wire,
                    Err(never) => match never {},
                };
                let (limits, app) = port.bind_with(consumer);
                let pool = plan
                    .bind(wire, hash, origin, leaf, inner)
                    .prepare::<_, _, _, sync::Preserve, _, Network, 16>(
                        limits,
                        failures::Root,
                        app,
                        snapshot,
                        core.driver(),
                    )
                    .map_err(|error| lending::Error::Build(Failure::Connector(error)))?;
                OBSERVE
                    .run(core, pool, GUARD, |app| {
                        let handle = app.root_client();
                        Ok::<R, Infallible>(run(Scope { app, handle }))
                    })
                    .map_err(lending::Error::Run)
            },
            report,
        );
        let value = provider::Failure::resolve(result, &mut MaybeUninit::uninit())
            .map_err(server::Plan::failure);
        failures.finish(value.map_err(Error::Execution)?)
    }
}

/// Live HTTPS client bound to one application and TLS-storage lifetime.
pub struct Scope<
    'borrow,
    'app: 'borrow,
    'env: 'd,
    's,
    'w,
    'd: 'app + 'w,
    Report: event::Report<Event = crate::common::Reported>,
> {
    pub app: &'borrow mut session::App<'app, 'env, 'd, Owner<'s, 'w, 'd>, Report>,
    pub handle: Handle<'app, 'd, Provider<'s, 'w, 'd>>,
}

impl<'s, 'w, 'd, Report: event::Report<Event = crate::common::Reported>>
    Scope<'_, '_, '_, 's, 'w, 'd, Report>
where
    Owner<'s, 'w, 'd>: executor::raw::App<'d>,
{
    pub fn wait(&mut self) -> Result<(), WaitError> {
        let handle = self.handle;
        fibers::TEST
            .try_run(self.app, handle.wait_active())
            .map_err(WaitError::Drive)?
            .map_err(WaitError::Connector)
    }
}
