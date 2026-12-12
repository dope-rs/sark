pub mod bytes;
pub mod echo;
pub mod peer;

use dope_test::harness::Executor;
use std::{cell::Cell, fmt, net::SocketAddr, time::Duration};

use dope::{
    core::{
        driver::route::{FrameworkTag, KeyTag, Tag, kind, table::conn},
        executor::{session::OBSERVE},
        io::socket::{self, Listener, option},
    },
    manifold::{
        app::receive::limits::Budget,
        network::{
            listener::{Domain, Watch, config},
            wire,
        },
        timing::interval::Interval,
    },
    net::{link::egress, tcp},
    runtime::{process, random::HashState},
};
use dope_test::{harness::observe::VecCellExt as _, reclaim::Reports};
use o3::buffer::hold::limits::Bound;
use sark_core::life::{self, audit, mode};
use sark_fiber::{Config, Throughput};
use sark_h1::server::{listener, run};
use sark_ws::server::{Session, app::Sink};

use crate::common::client::Shutdown;

pub const FRAME: usize = 16 * 1024 * 1024;

pub struct State<H> {
    pub sink: H,
    pub message: usize,
}

#[sark_fiber::request]
pub struct Opening {}

#[sark_fiber::duplex]
pub(crate) fn open<H: Sink + Copy>(_: Opening, state: &State<H>) -> Session<H> {
    Session::new(state.sink, FRAME, state.message)
}

sark_fiber::define_route! {
    pub Routes<H: Sink + Copy>: State<H> => {
        WS "/" => open,
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Seen {
    Failed,
    Diagnostic,
    Input,
    Deadline,
    Closed,
    Audit,
}

pub struct Probe<'a> {
    pub diagnostics: &'a Cell<Vec<String>>,
    pub seen: &'a dyn Fn(Seen),
}

impl<C: Copy> life::Observer<C, u64> for Probe<'_> {
    fn observe(&mut self, event: life::Event<C, u64>) {
        match event {
            life::Event::InputFinished(_) => (self.seen)(Seen::Input),
            life::Event::ExchangeDeadlineExpired { .. } => (self.seen)(Seen::Deadline),
            life::Event::SessionClosed(_) => (self.seen)(Seen::Closed),
            _ => {}
        }
    }

    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        self.diagnostics.push(format!("{cause:?}"));
        (self.seen)(Seen::Diagnostic);
    }

    fn audit(&mut self, _: C, _: audit::Snapshot) {
        (self.seen)(Seen::Audit);
    }
}

pub struct Plan {
    pub connections: usize,
    pub head: Duration,
    pub held: Option<usize>,
}

impl Default for Plan {
    fn default() -> Self {
        Self {
            connections: 16,
            head: Duration::from_secs(10),
            held: None,
        }
    }
}

impl Plan {
    pub fn serve<H: Sink + Copy>(
        self,
        context: process::Shutdown<'_>,
        bound: Listener,
        state: &State<H>,
        probe: Probe<'_>,
    ) {
        let bind: SocketAddr = bound.local_addr();
        let prepared = config::Prepared::<sark_fiber::Tcp> {
            bind,
            connections: conn::Capacity::try_from(self.connections).expect("connection capacity"),
            per_ip: None,
            direct_flights: self.held.map_or(self.connections, |_| 1).into(),
            backlog: socket::Backlog::fixed::<16>(),
            stream: tcp::StreamConfig {
                send_buffer_size: self
                    .held
                    .map(|size| option::Buffer::try_from(size).expect("send buffer")),
                no_delay: Some(option::Switch::On),
                ..Default::default()
            },
            transport: socket::Config::for_tcp(Some(socket::Reuse::Port), None),
            egress: match self.held {
                Some(_) => egress::Config::shared(egress::Credit::fixed::<0, 0>()),
                None => Default::default(),
            },
        };
        let plan: run::Plan<KeyTag<0>, KeyTag<1>, Throughput> =
            listener::Config::new(prepared, self.head).plan();
        let (plan, clock, layout) = plan
            .gated_scoped()
            .with_bound(bound)
            .prepare()
            .expect("server resources");
        let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        Executor(context, layout)
            .try_run(&mut reports, |session, domains, root| {
                let config = Config::new(self.connections)
                    .with_budget(Budget::new(Bound::new(64 * 1024), 0));
                let (install, deadline) = plan.into_install(wire::Identity);
                let hash = HashState::new(session.driver(), Domain::for_listener(0));
                let prepared = install
                    .prepare(hash, session.driver(), root.split().1.split().1.rank::<0>())
                    .expect("listener preparation");
                let binding = prepared.binding(session.driver().driver_ref());
                let mut watcher = Watch::new();
                let (handle, wait) = watcher.split();
                let app = Routes::try_new(
                    state,
                    config,
                    mode::Observed::new(probe),
                    binding,
                    deadline,
                    &clock,
                )
                .expect("WebSocket app");
                let listener = prepared
                    .build(app, handle, session.driver(), domains)
                    .expect("listener build");
                let date =
                    Interval::<KeyTag<1>>::every_second(session.driver()).expect("Date interval");
                let root = run::Root::new(listener, &clock, date);
                let done = OBSERVE.run(session, root, (), |app| app.drive_until((), wait));
                let (drive, shutdown) = watcher.finish(done).expect("session");
                assert!(shutdown.is_none(), "{shutdown:?}");
                let _ = drive.expect("drive");
            })
            .expect("driver retirement");
        Shutdown.try_observe(reports).expect("native reclamation");
    }
}
