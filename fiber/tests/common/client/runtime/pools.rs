use crate::common::Probe as _;
use dope::core::dope_sys::io::reactor::event;
use dope_fiber::session::Drive as _;
use std::{fmt::Debug, io, mem::MaybeUninit, net, time};

use dope::core::executor::session::{self, PROPAGATE};
use dope::core::{BranchError, executor};

use dope::core::driver::route::KeyTag;
use dope::core::topology::lending;
use dope::manifold::app::env;
use dope::manifold::network::wire;
use dope::manifold::network::wire::terminal;
use dope::manifold::service::{bindings::failures, health, sync};
use dope::manifold::{service, timing};
use dope::net::tcp;
use dope::runtime::random::HashState;
use dope_test::turn;
use sark_client::protocol::response;
use sark_client::{Ready, channel, config, exchange::Stream, session::Connector};

use crate::common::client::runtime::{Failure, Fixed, Handle, WaitError, cases::stream::Exchange};

type Network = env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>;
type Provider<'s, 'd> = Connector<'s, KeyTag<0>, channel::Port<'d, 'd>>;

type Owner<'s, 'd> = Fixed<'d, 'd, Provider<'s, 'd>, Network>;

const BACKOFF: (time::Duration, time::Duration) = (
    time::Duration::from_millis(200),
    time::Duration::from_secs(1),
);

pub struct Plan {
    http: channel::Plan,
    address: net::SocketAddr,
}

impl Plan {
    pub fn try_wait(
        timers: usize,
        idle: Option<time::Duration>,
    ) -> Result<(Self, net::SocketAddr), BranchError<io::Error, Failure>> {
        let addr = net::TcpListener::bind("127.0.0.1:0")
            .and_then(|socket| socket.local_addr())
            .map_err(BranchError::First)?;
        let mut config = config::Config::try_new("127.0.0.1")
            .map_err(Failure::Host)
            .map_err(BranchError::Second)?;
        if let Some(timeout) = idle {
            config = config.idle_timeout(timeout);
        }
        let plan = Self::new(addr, config, 1, timers)
            .map_err(Failure::Config)
            .map_err(BranchError::Second)?;
        Ok((plan, addr))
    }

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
        R: Debug,
        Report: event::Report<Event = crate::common::Reported>,
    >(
        self,
        context: C,
        run: impl for<'borrow, 'app, 'env, 's, 'd> FnOnce(
            Scope<'borrow, 'app, 'env, 's, 'd, Report, C::Shutdown>,
        ) -> R,
        report: &mut Report,
    ) -> Result<R, String>
    where
        <C::Shutdown as executor::Startup>::Error: Debug,
    {
        self.enter_at(context, (), |app, _| run(app), report)
    }

    pub fn enter_at<
        C: executor::Build,
        T: super::Start,
        R: Debug,
        Report: event::Report<Event = crate::common::Reported>,
    >(
        self,
        context: C,
        timing: T,
        run: impl for<'borrow, 'app, 'env, 's, 'd> FnOnce(
            Scope<'borrow, 'app, 'env, 's, 'd, Report, C::Shutdown>,
            T::Source<'d>,
        ) -> R,
        report: &mut Report,
    ) -> Result<R, String>
    where
        <C::Shutdown as executor::Startup>::Error: Debug,
    {
        let Self { http, address } = self;
        let (plan, layout) = super::topology(&http, BACKOFF).map_err(super::diagnostic)?;
        super::completed(
            super::executor(context, layout, &mut Default::default())?.run(
                (),
                (http, plan, address, timing, run),
                |(http, plan, address, timing, run),
                 _,
                 core,
                 (domain, inner): &mut (_, _),
                 root| {
                    let (outer, routes) = root.split();
                    let key = routes.split().1.rank::<0>();
                    let mut place = MaybeUninit::uninit();
                    let port = http
                        .try_build(core.driver(), &mut place, outer, domain)
                        .map_err(|error| lending::Error::Build(Failure::Port(error)))?;
                    let hash = HashState::new(core.driver(), health::Domain::DEFAULT);
                    let snapshot = service::Snapshot::from_one(
                        service::Revision::new(1),
                        service::Endpoint::new(address, address),
                    );
                    let (limits, app) = port.bind();
                    let wire = wire::Identity;
                    let pool = plan
                        .bind(wire, hash, key, inner)
                        .prepare::<_, _, _, sync::Preserve, _, Network, 16>(
                            limits,
                            failures::Root,
                            app,
                            snapshot,
                            core.driver(),
                        )
                        .map_err(|error| lending::Error::Build(Failure::Connector(error)))?;
                    let start = timing
                        .origin(core.driver_ref())
                        .map_err(lending::Error::Build)?;
                    PROPAGATE
                        .run(core, pool, start, |app| {
                            let handle = app.root_client();
                            run(Scope { app, handle }, start)
                        })
                        .map_err(lending::Error::Run)
                },
                report,
            ),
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
    pub handle: Handle<'app, 'd, Provider<'s, 'd>>,
}

impl<'app, 's, 'd, Report: event::Report<Event = crate::common::Reported>, Q>
    Scope<'_, 'app, '_, 's, 'd, Report, Q>
where
    Owner<'s, 'd>: executor::raw::App<'d>,
    Q: executor::Startup,
{
    /// Waits until the fixed connector admits its endpoint.
    pub fn wait(&mut self) -> Result<(), WaitError> {
        let handle = self.handle;
        turn::TEST
            .try_run(self.app, handle.wait_active())
            .map_err(WaitError::Drive)?
            .map_err(WaitError::Connector)
    }

    pub fn drain<P: ?Sized + 'app>(
        &mut self,
        stream: &mut Stream<'app, 'd, P, KeyTag<0>, terminal::Error<'d, wire::Identity>>,
    ) -> Result<(usize, Option<u16>, usize), Exchange<'d>> {
        let mut status = None;
        let mut body = 0;
        let mut extras = 0;
        while let Some(event) = self.app.drive((), &mut *stream).map_err(Exchange::Drive)? {
            match event.map_err(|error| Exchange::Response(error.widen()))? {
                response::Event::Head(head) => status = Some(head.status().as_u16()),
                response::Event::Data(data) => body += data.as_slice().len(),
                response::Event::Informational(_) | response::Event::Trailers(_) => extras += 1,
            }
        }
        Ok((extras, status, body))
    }
}
