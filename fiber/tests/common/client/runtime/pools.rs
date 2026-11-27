use std::{net, time};

use dope::core::driver::life::creation::Attempt;
use dope::core::driver::life::domain::Teardown;
use dope::core::driver::route::KeyTag;
use dope::core::driver::schedule::clock;
use dope::core::driver::settings::claim::Needs;
use dope::core::executor;
use dope::core::executor::{Build as _, session};
use dope::core::io;
use dope::core::topology::lending;
use dope::manifold::app::env;
use dope::manifold::network::wire::domain;
use dope::manifold::network::{client, wire};
use dope::manifold::service::{health, sync};
use dope::manifold::{service, timing};
use dope::net::tcp;
use dope::runtime::random::HashState;
use dope_fiber::BlockOn;
use dope_test::{fibers, harness::GUARD, scope::Run};
use sark_client::protocol::response;
use sark_client::{Ready, Stream, channel, config, request, session::Connector};

use crate::common::client::runtime::{Failure, WaitError, cases::stream::Exchange};

type Network = env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>;

type Owner<'s, 'd> = client::Pool<
    'd,
    'd,
    KeyTag<0>,
    MAX_CONNECTIONS,
    Connector<'s, KeyTag<0>, channel::Port<'d, 'd>>,
    sync::Preserve,
    net::SocketAddr,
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

    pub fn enter<C: executor::Build, R, Report: io::Report>(
        self,
        context: C,
        run: impl for<'app, 'life, 's, 'd> FnOnce(Scope<'app, 'life, 's, 'd, Report, C::Shutdown>) -> R,
        report: &mut Report,
        terminal: fn(&dyn std::fmt::Debug) -> !,
    ) -> Result<R, Failure>
    where
        <C::Shutdown as executor::Startup>::Error: std::fmt::Debug,
    {
        let Self { http, address } = self;
        let plan = http.plan(BACKOFF.0, BACKOFF.1).map_err(Failure::Plan)?;
        let layout = Needs::from_tree(&(&http, &plan))
            .and_then(|needs| needs.resolve::<timing::Balanced>())
            .map_err(Failure::Claim)?;
        let mut attempt = Attempt::new();
        let mut teardown = Teardown::default();
        let mut finish = session::Completion::new();
        let generation = match context.try_build(&mut attempt, layout) {
            Ok(generation) => generation,
            Err(cause) => terminal(&("client driver", cause.kind())),
        };
        Ok(super::finish(
            executor::enter(
                generation,
                &mut teardown,
                (),
                Run::new(|_, mut session| {
                    let port = http
                        .try_build(&mut session.driver())
                        .map_err(|error| lending::Error::Build(Failure::Port(error)))?;
                    let hash = HashState::new(&session.driver(), health::Domain::DEFAULT);
                    let snapshot = service::Snapshot::from_one(
                        service::Revision::new(1),
                        service::Endpoint::new(address, address),
                    );
                    let setup = port.bind();
                    let wire = domain::Local::new(wire::Identity);
                    let pool = plan
                        .bind(wire, hash)
                        .prepare::<_, _, sync::Preserve, _, Network, 16>(
                            setup,
                            snapshot,
                            &mut session.driver(),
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
                        }
                    };
                    completed.finish(&mut finish)
                }),
                report,
            ),
            terminal,
        ))
    }

    pub fn enter_at<R, Report: io::Report>(
        self,
        offset: time::Duration,
        run: impl for<'app, 'life, 's, 'd> FnOnce(Clock<'app, 'life, 's, 'd, Report>) -> R,
        report: &mut Report,
        terminal: fn(&dyn std::fmt::Debug) -> !,
    ) -> Result<R, Failure> {
        let Self { http, address } = self;
        let plan = http.plan(BACKOFF.0, BACKOFF.1).map_err(Failure::Plan)?;
        let layout = Needs::from_tree(&(&http, &plan))
            .and_then(|needs| needs.resolve::<timing::Balanced>())
            .map_err(Failure::Claim)?;
        let mut attempt = Attempt::new();
        let mut teardown = Teardown::default();
        let mut finish = session::Completion::new();
        let generation = match ().try_build(&mut attempt, layout) {
            Ok(generation) => generation,
            Err(cause) => terminal(&("client driver", cause.kind())),
        };
        Ok(super::finish(
            executor::enter(
                generation,
                &mut teardown,
                (),
                Run::new(|_, mut session| {
                    let port = http
                        .try_build(&mut session.driver())
                        .map_err(|error| lending::Error::Build(Failure::Port(error)))?;
                    let hash = HashState::new(&session.driver(), health::Domain::DEFAULT);
                    let snapshot = service::Snapshot::from_one(
                        service::Revision::new(1),
                        service::Endpoint::new(address, address),
                    );
                    let setup = port.bind();
                    let wire = domain::Local::new(wire::Identity);
                    let pool = plan
                        .bind(wire, hash)
                        .prepare::<_, _, sync::Preserve, _, Network, 16>(
                            setup,
                            snapshot,
                            &mut session.driver(),
                        )
                        .map_err(|error| lending::Error::Build(Failure::Connector(error)))?;
                    let start = session
                        .driver()
                        .driver_ref()
                        .clock()
                        .now()
                        .try_add(offset)
                        .map_err(|error| lending::Error::Build(Failure::Clock(error)))?;
                    let completed = match session.admit(Some(start)) {
                        Ok(session) => session.with_at_for(pool, GUARD, |mut app| {
                            let handle = app.root_client();
                            run(Clock { app, handle, start })
                        }),
                        Err(failed) => {
                            drop(pool);
                            failed.complete()
                        }
                    };
                    completed.finish(&mut finish)
                }),
                report,
            ),
            terminal,
        ))
    }
}

/// Live fixed-endpoint HTTP client bound to one application lifetime.
pub struct Scope<'app, 'life: 'app, 's, 'd: 'life, Report: io::Report, Q = ()> {
    pub app: session::App<'app, 'life, 'd, Owner<'s, 'd>, Report, Q>,
    pub handle: Handle<'app, 's, 'd>,
}

impl<'app, 'life: 'app, 's, 'd: 'life, Report: io::Report, Q> Scope<'app, 'life, 's, 'd, Report, Q>
where
    Owner<'s, 'd>: executor::raw::App<'d>,
    Q: executor::Startup,
{
    /// Waits until the fixed connector admits its endpoint.
    pub fn wait(&mut self) -> Result<(), WaitError> {
        let handle = self.handle;
        fibers::TEST
            .try_run(&mut self.app, handle.wait_active())
            .map_err(WaitError::Drive)?
            .map_err(WaitError::Connector)
    }

    pub fn drain<P: ?Sized + 'app>(
        &mut self,
        stream: &mut Stream<'app, 'd, P, KeyTag<0>>,
    ) -> Result<(usize, Option<u16>, usize), Exchange<'d>> {
        let mut status = None;
        let mut body = 0;
        let mut extras = 0;
        while let Some(event) = self
            .app
            .block_on(stream.next_event())
            .map_err(Exchange::Drive)?
        {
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
pub struct Clock<'app, 'life: 'app, 's, 'd: 'life, Report: io::Report> {
    pub app: session::Manual<'app, 'life, 'd, Owner<'s, 'd>, Report>,
    pub handle: Handle<'app, 's, 'd>,
    pub start: clock::Deadline<'d>,
}
