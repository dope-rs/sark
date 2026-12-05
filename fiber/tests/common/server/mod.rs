use dope_tls::rustls;
use std::{convert::Infallible, net, ops::ControlFlow, time};

use dope::{
    core::{
        client::provider,
        driver::{
            route::{FrameworkTag, Identity, KeyTag, Tag, kind, table::conn},
            settings::{self, claim::Needs, errors},
        },
        executor::{self, session::Session},
        io::socket::{
            self, Listener,
            option::{Buffer, Switch},
        },
        topology::lending,
    },
    manifold::{
        self,
        network::listener::{Domain, ExecutionError, Watch, config},
        timing::interval::Interval,
    },
    net::tcp,
    runtime::random::HashState,
};
use dope_test::{
    harness::{
        observe::VecCellExt as _,
        server::{self, Pair},
    },
    reclaim::Reports,
};
use sark_core::life::{self, mode};
use sark_fiber::{Config, Throughput, server::Build};
use sark_h1::server::{date, listener, run};

use crate::common::{client::Shutdown, route::keep::KeepAliveDispatch};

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

impl Plan {
    pub fn try_run<C, O>(
        plan: run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, Throughput>,
        context: C,
        listener: Listener,
        observer: O,
    ) -> Result<
        (),
        provider::Error<
            (
                O,
                run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, Throughput>,
                date::Clock,
            ),
            Build<Infallible>,
            executor::Requested<C::Shutdown>,
            ExecutionError,
            C::Shutdown,
        >,
    >
    where
        C: executor::Build,
        O: for<'d> life::Observer<Id<'d, KeyTag<HTTP_LISTENER_ID>>, u64>,
    {
        let (plan, clock, layout) = plan
            .with_bound(listener)
            .prepare()
            .map_err(|cause| provider::Error::build(Build::Prepare(cause)))?;
        let exec = match context.try_build(layout) {
            Ok(exec) => exec,
            Err(cause) => {
                return Err(provider::Error::Create {
                    operation: (observer, plan, clock),
                    cause,
                });
            }
        };
        let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let _done = provider::Error::completed(exec.run(
            (),
            (observer, plan, clock),
            |(observer, plan, clock), _, session| {
                let (install, deadline) = plan.into_install(wire::Identity);
                let hash = HashState::new(&session.driver(), Domain::for_listener(0));
                let prepared = install
                    .prepare(hash, &mut session.driver())
                    .map_err(manifold::BuildError::Create)
                    .map_err(Build::Listener)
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
                    .build(app, &watch, &mut session.driver())
                    .map_err(manifold::BuildError::Create)
                    .map_err(Build::Listener)
                    .map_err(lending::Error::Build)?;
                let date = Interval::<KeyTag<DATE_UPDATER_ID>>::every_second(&mut session.driver())
                    .map_err(manifold::BuildError::Create)
                    .map_err(Build::Listener)
                    .map_err(lending::Error::Build)?;
                let root = run::Root::new(listener, &clock, date);
                let outcome =
                    Session::run_for(session, root, time::Duration::from_secs(2), |app| {
                        app.run(()).map(ControlFlow::Continue)
                    });
                watch.finish(outcome).map_err(lending::Error::Run)
            },
            &mut reports,
        ))?;
        std::assert_matches!(Shutdown.try_observe(reports), Ok(()), "native reclamation");
        Ok(())
    }

    pub fn isolated() -> Result<
        (
            Pair,
            run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, sark_fiber::Throughput>,
        ),
        server::Error,
    > {
        let pair = Pair::bind()?;
        let plan = Self::new(pair.addr(), time::Duration::from_secs(10)).build();
        Ok((pair, plan))
    }

    /// Observes retirement against this server's resolved descriptor allocation.
    pub fn try_reports(plan: &impl settings::Resource) -> Result<Reports<1>, errors::Claim> {
        Ok(Reports::new(
            Needs::from_tree(plan)?.resolve::<sark_fiber::Throughput>()?,
            [<FrameworkTag<kind::Any> as Tag>::ROUTE],
        ))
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
    pub fn build(
        self,
    ) -> run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, sark_fiber::Throughput> {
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
use dope_tls::tls::{self};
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
