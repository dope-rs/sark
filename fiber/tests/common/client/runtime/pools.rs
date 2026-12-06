use dope::core::dope_sys::io::reactor::event;
use std::{net, time};

use dope::core::driver::schedule::clock;
use dope::core::driver::settings::claim::Needs;
use dope::core::executor;
use dope::core::executor::{
    Build as _,
    session::{self, Session},
};

use dope::core::driver::route::KeyTag;
use dope::core::topology::lending;
use dope::manifold::app::env;
use dope::manifold::client::conn::engine::Machine;
use dope::manifold::network::wire;
use dope::manifold::service::{bindings::failures, discover, health, sync};
use dope::manifold::{service, timing};
use dope::net::tcp;
use dope::runtime::random::HashState;
use dope_test::{fibers, harness::GUARD};
use sark_client::protocol::response;
use sark_client::{Ready, Stream, channel, config, request, session::Connector};

use crate::common::client::runtime::{Failure, WaitError, cases::stream::Exchange};

type Network = env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>;

type Owner<'s, 'd> = Machine<
    'd,
    'd,
    KeyTag<0>,
    Connector<'s, KeyTag<0>, channel::Port<'d, 'd>>,
    service::Pool<
        'd,
        KeyTag<0>,
        tcp::Tcp,
        sync::Preserve,
        net::SocketAddr,
        16,
        discover::Silent<MAX_CONNECTIONS>,
    >,
    Network,
>;

type Handle<'app, 's, 'd> =
    request::Handle<'app, 'd, 'd, Connector<'s, KeyTag<0>, channel::Port<'d, 'd>>>;

const MAX_CONNECTIONS: usize = u32::MAX as usize;

const BACKOFF: (time::Duration, time::Duration) = (
    time::Duration::from_millis(200),
    time::Duration::from_secs(1),
);

pub struct Plan {
    http: channel::Plan,
    address: net::SocketAddr,
}

impl Plan {
    pub fn new(
        address: net::SocketAddr,
        config: config::Config,
        capacity: usize,
        timers: usize,
    ) -> Result<Self, config::Error> {
        let http = channel::Plan::new(
            config,
            channel::Topology::new(capacity, timers).with_target(capacity),
        )?;
        Ok(Self { http, address })
    }

    pub fn enter<
        C: executor::Build,
        R: std::fmt::Debug,
        Report: event::Report<Event = crate::common::Reported>,
    >(
        self,
        context: C,
        run: impl for<'borrow, 'app, 'env, 's, 'd> FnOnce(
            Scope<'borrow, 'app, 'env, 's, 'd, Report, C::Shutdown>,
        ) -> R,
        report: &mut Report,
    ) -> R
    where
        <C::Shutdown as executor::Startup>::Error: std::fmt::Debug,
    {
        let Self { http, address } = self;
        let plan = http.plan(BACKOFF.0, BACKOFF.1).expect("client plan");
        let layout = Needs::from_tree(&(&http, &plan))
            .and_then(|needs| needs.resolve::<timing::Balanced>())
            .expect("client resources");
        let mut place = Default::default();
        let exec = context
            .try_build(layout, &mut place)
            .unwrap_or_else(|error| panic!("driver creation: {:?}", error.kind()));
        exec.observe(
            (),
            (http, plan, address, run),
            |(http, plan, address, run), _, core| {
                let port = http
                    .try_build(core.driver())
                    .map_err(|error| lending::Error::Build(Failure::Port(error)))?;
                let hash = HashState::new(core.driver(), health::Domain::DEFAULT);
                let snapshot = service::Snapshot::from_one(
                    service::Revision::new(1),
                    service::Endpoint::new(address, address),
                );
                let (limits, app) = port.bind();
                let wire = wire::Identity;
                let pool = plan
                    .bind(wire, hash)
                    .prepare::<_, _, _, sync::Preserve, _, Network, 16>(
                        limits,
                        failures::Root,
                        app,
                        snapshot,
                        core.driver(),
                    )
                    .map_err(|error| lending::Error::Build(Failure::Connector(error)))?;
                Session::run_for(core, pool, GUARD, |app| {
                    let handle = app.root_client();
                    run(Scope { app, handle })
                })
                .map_err(lending::Error::Run)
            },
            report,
            super::completed,
        )
    }

    pub fn enter_at<R: std::fmt::Debug, Report: event::Report<Event = crate::common::Reported>>(
        self,
        offset: time::Duration,
        run: impl for<'borrow, 'app, 'env, 's, 'd> FnOnce(
            Clock<'borrow, 'app, 'env, 's, 'd, Report>,
        ) -> R,
        report: &mut Report,
    ) -> R {
        let Self { http, address } = self;
        let plan = http.plan(BACKOFF.0, BACKOFF.1).expect("client plan");
        let layout = Needs::from_tree(&(&http, &plan))
            .and_then(|needs| needs.resolve::<timing::Balanced>())
            .expect("client resources");
        let mut place = Default::default();
        let exec = ()
            .try_build(layout, &mut place)
            .unwrap_or_else(|error| panic!("driver creation: {:?}", error.kind()));
        exec.observe(
            (),
            (http, plan, address, offset, run),
            |(http, plan, address, offset, run), _, core| {
                let port = http
                    .try_build(core.driver())
                    .map_err(|error| lending::Error::Build(Failure::Port(error)))?;
                let hash = HashState::new(core.driver(), health::Domain::DEFAULT);
                let snapshot = service::Snapshot::from_one(
                    service::Revision::new(1),
                    service::Endpoint::new(address, address),
                );
                let (limits, app) = port.bind();
                let wire = wire::Identity;
                let pool = plan
                    .bind(wire, hash)
                    .prepare::<_, _, _, sync::Preserve, _, Network, 16>(
                        limits,
                        failures::Root,
                        app,
                        snapshot,
                        core.driver(),
                    )
                    .map_err(|error| lending::Error::Build(Failure::Connector(error)))?;
                let start = core
                    .driver()
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(offset)
                    .map_err(|error| lending::Error::Build(Failure::Clock(error)))?;
                Session::run_at(core, pool, start, GUARD, |app| {
                    let handle = app.root_client();
                    run(Clock { app, handle, start })
                })
                .map_err(lending::Error::Run)
            },
            report,
            super::completed,
        )
    }
}

/// Live fixed-endpoint HTTP client bound to one application lifetime.
pub struct Scope<
    'borrow,
    'app: 'borrow,
    'env: 'd,
    's,
    'd: 'app,
    Report: event::Report<Event = crate::common::Reported>,
    Q = (),
> {
    pub app: &'borrow mut session::App<'app, 'env, 'd, Owner<'s, 'd>, Report, Q>,
    pub handle: Handle<'app, 's, 'd>,
}

impl<
    'borrow,
    'app: 'borrow,
    'env: 'd,
    's,
    'd: 'app,
    Report: event::Report<Event = crate::common::Reported>,
    Q,
> Scope<'borrow, 'app, 'env, 's, 'd, Report, Q>
where
    Owner<'s, 'd>: executor::raw::App<'d>,
    Q: executor::Startup,
{
    /// Waits until the fixed connector admits its endpoint.
    pub fn wait(&mut self) -> Result<(), WaitError> {
        let handle = self.handle;
        fibers::TEST
            .try_run(self.app, handle.wait_active())
            .map_err(WaitError::Drive)?
            .map_err(WaitError::Connector)
    }

    pub fn drain<P: ?Sized + 'app>(
        &mut self,
        stream: &mut Stream<'app, 'd, P, KeyTag<0>, wire::terminal::Error<'d, wire::Identity>>,
    ) -> Result<(usize, Option<u16>, usize), Exchange<'d>> {
        let mut status = None;
        let mut body = 0;
        let mut extras = 0;
        while let Some(event) = self.app.drive(&mut *stream).map_err(Exchange::Drive)? {
            match event.map_err(|error| Exchange::Response(error.widen()))? {
                response::Event::Head(head) => status = Some(head.status().as_u16()),
                response::Event::Data(data) => body += data.len(),
                response::Event::Informational(_) | response::Event::Trailers(_) => extras += 1,
            }
        }
        Ok((extras, status, body))
    }
}

/// Logical-clock fixed client bound to one application lifetime.
pub struct Clock<
    'borrow,
    'app: 'borrow,
    'env: 'd,
    's,
    'd: 'app,
    Report: event::Report<Event = crate::common::Reported>,
> {
    pub app: &'borrow mut session::App<'app, 'env, 'd, Owner<'s, 'd>, Report>,
    pub handle: Handle<'app, 's, 'd>,
    pub start: clock::Deadline<'d>,
}
