pub mod bytes;
pub mod echo;
pub mod opening;
pub mod peer;

use std::{convert::Infallible, fmt, io, time::Duration};

use dope::{
    core::{
        BranchError, Errno,
        driver::{
            route::{KeyTag, table::conn},
            settings::errors,
        },
        executor::session::{self, OBSERVE},
        io::socket::{self, Listener, option},
    },
    manifold::{
        app::{creation, receive::limits::Budget},
        network::{
            listener::{Domain, ExecutionError, Watch, config},
            wire,
        },
        timing::interval::Interval,
    },
    net::{link::egress, tcp},
    runtime::{
        process::{self, failure::bus},
        random::HashState,
    },
};
use dope_test::{
    harness::{Executor, scenario::run, server},
    reclaim,
};
use o3::buffer::hold::limits::Bound;
use sark_core::life::{self, audit, mode};
use sark_fiber::Config;
use sark_h1::server::{
    listener::{self, bind},
    run::{Root, prepare},
};
use sark_ws::{
    frame,
    server::{Session, app::Sink},
};

use crate::common::{Topology, client::Shutdown};

#[derive(Debug)]
pub enum Failure {
    Io(io::Error),
    Window(Errno),
    Frame(frame::Error),
    Short,
    Plan(frame::PlanError),
    Wire(frame::BindError),
    Bind(server::Error),
    Run(run::Error<Infallible>),
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Debug)]
pub enum Start {
    Buffer(option::Error),
    Layout(BranchError<prepare::Error, errors::Claim>),
    Driver(String),
    Create(creation::Error),
    App(bind::Error),
    Session(session::Error<Infallible, bus::Fault>),
    Drive(ExecutionError),
    Reclaim(reclaim::Error),
}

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

#[derive(Default)]
pub struct Probe {
    pub diagnostics: Vec<String>,
    pub inputs: usize,
}

impl<C: Copy> life::Observer<C, u64> for &mut Probe {
    fn observe(&mut self, event: life::Event<C, u64>) {
        let failure = match event {
            life::Event::InputFinished(_) => {
                self.inputs += 1;
                None
            }
            life::Event::InputFailed { cause, .. } => Some(cause),
            _ => None,
        };
        assert!(failure.is_none(), "WebSocket body decode: {failure:?}");
    }

    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        self.diagnostics.push(format!("{cause:?}"));
    }

    fn audit(&mut self, _: C, state: audit::Snapshot) {
        assert!(state.is_zero(audit::Capability::REQUEST_OWNERS));
    }
}

pub struct Plan {
    pub connections: conn::Capacity,
    pub head: Duration,
    pub held: Option<usize>,
}

impl Default for Plan {
    fn default() -> Self {
        Self {
            connections: conn::Capacity::fixed::<16>(),
            head: Duration::from_secs(10),
            held: None,
        }
    }
}

impl Plan {
    pub fn held<const N: usize>(size: usize) -> Self {
        Self {
            connections: conn::Capacity::fixed::<N>(),
            held: Some(size),
            ..Default::default()
        }
    }

    pub fn try_serve<H: Sink + Copy>(
        self,
        context: process::Shutdown<'_>,
        bound: Listener,
        state: &State<H>,
        probe: &mut Probe,
    ) -> Result<(), Start> {
        use crate::common::server::Plan;
        let count = self.connections.nonzero().get();
        let prepared = config::Prepared::<sark_fiber::Tcp> {
            bind: bound.local_addr(),
            connections: self.connections,
            per_ip: None,
            direct_flights: self.held.map_or(count, |_| 1).into(),
            backlog: socket::Backlog::fixed::<16>(),
            stream: tcp::StreamConfig {
                send_buffer_size: self
                    .held
                    .map(option::Buffer::try_from)
                    .transpose()
                    .map_err(Start::Buffer)?,
                no_delay: Some(option::Switch::On),
                ..Default::default()
            },
            transport: socket::Config::for_tcp(Some(socket::Reuse::Port), None),
            egress: match self.held {
                Some(_) => egress::Config::shared(egress::Credit::fixed::<0, 0>()),
                None => Default::default(),
            },
        };
        let plan: Topology = listener::Config::new(prepared, self.head).plan();
        let (plan, clock, layout) = plan
            .gated_scoped()
            .with_bound(bound)
            .prepare()
            .map_err(Start::Layout)?;
        let mut reports = Plan::reports(layout);
        let _done = Executor(context, layout)
            .try_run(&mut reports, |session, domains, root| {
                let config = Config::new(count).with_budget(Budget::new(Bound::new(64 * 1024), 0));
                let (install, deadline) = plan.into_install(wire::Identity);
                let hash = HashState::new(session.driver(), Domain::for_listener(0));
                let prepared = install
                    .prepare(hash, session.driver(), root.split().1.split().1.rank::<0>())
                    .map_err(Start::Create)?;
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
                .map_err(Start::App)?;
                let listener = prepared
                    .build(app, handle, session.driver(), domains)
                    .map_err(Start::Create)?;
                let date =
                    Interval::<KeyTag<1>>::every_second(session.driver()).map_err(Start::Create)?;
                let root = Root::new(listener, &clock, date);
                let done = OBSERVE.run(session, root, (), |app| app.drive_until((), wait));
                let (drive, shutdown) = watcher.finish(done).map_err(Start::Session)?;
                assert!(shutdown.is_none(), "{shutdown:?}");
                drive.map_err(Start::Drive)
            })
            .map_err(Start::Driver)??;
        Shutdown.try_observe(reports).map_err(Start::Reclaim)
    }
}
