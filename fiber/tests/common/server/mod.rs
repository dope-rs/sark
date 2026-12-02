use std::{fmt, net, time};

use dope::{
    core::executor,
    core::{
        BranchError,
        driver::{
            route::{FrameworkTag, Identity, KeyTag, Tag, kind, table::conn},
            settings::{self, claim::Needs, errors},
        },
        io::socket::{
            self,
            option::{Buffer, Switch},
        },
    },
    manifold::{app::receive, network::listener::config},
    net::tcp,
};
use dope_test::{
    harness::{observe::VecCellExt as _, server::Pair},
    reclaim::Reports,
};
use sark_fiber::{Config, server::Serve};
use sark_h1::server::{listener, run};

pub fn completed<I: fmt::Debug, O, Q: executor::Startup>(
    result: &Result<executor::Requested<Q>, sark_fiber::server::Error<O, I, Q>>,
) where
    Q::Error: fmt::Debug,
{
    use dope::core::topology::lending;
    use sark_fiber::server::Error;
    match result {
        Ok(_) => {}
        Err(Error::Output(cause)) => {
            Err::<(), _>(cause).expect("server execution");
        }
        Err(Error::Run(lending::Error::Build(cause))) => {
            Err::<(), _>(cause).expect("server construction");
        }
        Err(Error::Run(lending::Error::Run(cause))) => {
            Err::<(), _>(cause.cause()).expect("server session");
        }
        Err(Error::Create { cause, .. }) => {
            Err::<(), _>(cause.kind()).expect("server creation");
        }
        Err(error @ Error::Close(_)) => {
            Err::<(), _>(error.cause()).expect("server retirement");
        }
    }
}

pub fn reclaimed(reports: &Reports<1>) {
    assert!(
        reports.events().expect("reclaimed resources").is_empty(),
        "server retirement: {reports:?}"
    );
}

/// Maximum connection count shared by deterministic server scenarios.
pub const MAX_CONNECTIONS: usize = 16;

/// Listener identifier used by the HTTP test topology.
pub const HTTP_LISTENER_ID: u8 = 0;

/// Date-updater identifier used by the HTTP test topology.
pub const DATE_UPDATER_ID: u8 = 1;

pub(super) type Http1Plan =
    run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, sark_fiber::Throughput>;

pub fn try_serve<A, S>(
    plan: Http1Plan,
    context: impl executor::Build<Shutdown: executor::Startup<Error: fmt::Debug>>,
    listener: socket::Listener,
    state: S,
    tasks: usize,
) -> Result<(), BranchError<run::prepare::Error, errors::Claim>>
where
    A: Serve<S, Input = receive::Coupled, Config = Config>,
{
    let reports = Plan::try_reports(&plan).map_err(BranchError::Second)?;
    let (result, reports) = A::serve_observed(
        plan.with_bound(listener),
        context,
        state,
        Config::new(tasks),
        reports,
    );
    let result = match result {
        Err(sark_fiber::server::Error::Run(dope::core::topology::lending::Error::Build(
            sark_fiber::server::Build::Prepare(cause),
        ))) => return Err(cause),
        result => result,
    };
    completed(&result);
    drop(result);
    reclaimed(&reports);
    Ok(())
}

/// Canonical deterministic Sark server topology.
pub struct Plan {
    bind: net::SocketAddr,
    head_timeout: time::Duration,
    buffers: Option<Buffer>,
}

impl Plan {
    pub fn isolated() -> (Pair, Http1Plan) {
        let pair = Pair::bind().expect("bind isolated listener");
        let plan = Self::new(pair.addr(), time::Duration::from_secs(10)).build();
        (pair, plan)
    }

    pub fn serve<A: Serve<(), Input = receive::Coupled, Config = Config>>(
        client: impl FnOnce(net::SocketAddr),
    ) {
        let (pair, plan) = Self::isolated();
        pair.run(
            |context, listener| try_serve::<A, _>(plan, context, listener, (), MAX_CONNECTIONS),
            client,
        )
        .expect("H1 test server");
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
    pub fn build(self) -> Http1Plan {
        self.build_for()
    }

    pub fn build_for<L: Identity, D: Identity>(self) -> run::Plan<L, D, sark_fiber::Throughput> {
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
        transport: tcp::Config::for_tcp(Some(socket::Reuse::Port), None),
        egress: Default::default(),
    }
}

pub mod accept;

use std::cell::Cell;

use dope::manifold::network::listener::conn::Id;
use dope::manifold::network::wire;
use dope_tls::tls::{self, roles};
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

impl failure::Policy<tls::Tls<roles::Server>> for State<'_> {
    fn open_failed<'w>(&self, cause: open::Error<'w, tls::Tls<roles::Server>>)
    where
        tls::Tls<roles::Server>: 'w,
    {
        self.0.push(Failure::Open(cause.into_cause()));
    }

    fn wire_failed<'w, 'd: 'w, ID: Identity>(
        &self,
        conn: Id<'d, ID>,
        cause: terminal::Error<'w, tls::Tls<roles::Server>>,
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
