use std::net;

use dope::core::driver::life::creation::Attempt;
use dope::core::driver::life::domain::Teardown;
use dope::core::driver::route::{FrameworkTag, Identity, KeyTag, Tag, kind};
use dope::core::driver::route::table::conn;
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::errors;
use dope::core::io::{Reclaimed, socket};
use dope::core::io::socket::{Listener, option};
use dope::manifold;
use dope::manifold::app::env;
use dope::manifold::app::env::quota;
use dope::manifold::network::{listener, wire};
use dope::manifold::network::listener::config::Flights;
use dope::manifold::network::listener::handler::{Application, Runtime, failures};
use dope::manifold::timing;
use dope::net::tcp;
use dope::manifold::network::wire::domain;
use dope::runtime::executor;
use dope::runtime::executor::session::Completion;
use dope::runtime::random::HashState;
use dope::runtime::topology::lending;
use dope_test::reclaim::{self, Reports};
use o3::alloc;
use sark_grpc::server::{
    Bank, Plan, config::Limits, mode,
    runtime::{direct, run, state::active},
    service::handler::Handler,
};
use sark_h2::server::{self, runtime, runtime::app::App};

const H2: u8 = 0;

#[derive(Debug)]
pub enum Error {
    Bank(alloc::Error),
    Config(server::ConfigError),
    Layout(errors::Claim),
    Reclaim(reclaim::Error),
}

/// Test-only H2 transport settings paired with gRPC semantic limits.
#[derive(Clone)]
pub struct Settings {
    pub bind: net::SocketAddr,
    pub connections: conn::Capacity,
    pub backlog: socket::Backlog,
    pub limits: Limits,
}

impl Settings {
    pub fn new(bind: net::SocketAddr, limits: Limits) -> Self {
        Self {
            bind,
            connections: conn::Capacity::fixed::<4>(),
            backlog: socket::Backlog::fixed::<16>(),
            limits,
        }
    }

    pub fn h2<ID: Identity>(&self) -> Result<runtime::Plan<ID>, server::ConfigError> {
        use dope::manifold::network::listener::config;

        let input = self.limits.input();
        runtime::Plan::new(
            config::Prepared {
                bind: self.bind,
                connections: self.connections,
                per_ip: Some(quota::PerIp::from(self.connections.count())),
                direct_flights: Flights::Minimum,
                backlog: self.backlog,
                stream: tcp::StreamConfig {
                    no_delay: Some(option::Switch::On),
                    ..Default::default()
                },
                transport: tcp::Config::for_tcp(Some(socket::Reuse::Port), None),
                egress: Default::default(),
            },
            settings::Receive::fixed::<4, { 1 << 20 }>(),
            server::Config {
                max_request_body_bytes: input.stream_bytes(),
                max_request_body_chunks: input.segments(),
                max_connection_body_bytes: input.bytes(),
                max_connection_body_chunks: input.segments(),
                max_outbound_bytes: self.limits.output().wire_bytes(),
            },
        )
    }

    pub fn bind<'a, 'watch, 'd, H: Handler, R>(
        plan: runtime::Plan<KeyTag<H2>>,
        app: Plan<'a, H, mode::Direct, R>,
        watch: &'watch listener::Watch<'d>,
        driver: &mut dope::core::driver::Context<'_, 'd>,
    ) -> Result<
        listener::Listener<
            'watch, 'd, 'd, KeyTag<H2>,
            App<'d, KeyTag<H2>, run::Service<'a, direct::Policy<H, active::Entry<'a>>>, wire::Identity, R>,
            env::Bundle<tcp::Tcp, wire::Identity, timing::Throughput>,
        >,
        manifold::BuildError<sark_h2::conn::config::Error>,
    >
    where
        App<'d, KeyTag<H2>, run::Service<'a, direct::Policy<H, active::Entry<'a>>>, wire::Identity, R>:
            Application<'d, KeyTag<H2>, Wire = wire::Identity>
                + Runtime<'d, 'd, KeyTag<H2>>,
    {
        let (install, protocol) = plan.into_install(domain::Local::new(wire::Identity));
        let app = app.build::<wire::Identity, KeyTag<H2>>(protocol).map_err(manifold::BuildError::Factory)?;
        let hash = HashState::new(driver, listener::Domain::for_listener(H2));
        let prepared = install.prepare(hash, driver).map_err(manifold::BuildError::Create)?;
        prepared.build(app, watch, driver).map_err(manifold::BuildError::Create)
    }

    pub fn try_serve_on<H: Handler, C: executor::Build>(
        self,
        handler: H,
        context: C,
        listener: Listener,
        terminal: fn(&dyn std::fmt::Debug) -> !,
    ) -> Result<Vec<Reclaimed>, Error>
    where
        for<'a, 'd> App<'d, KeyTag<H2>, run::Service<'a, direct::Policy<H, active::Entry<'a>>>>:
            Application<'d, KeyTag<H2>, Wire = wire::Identity>
                + Runtime<'d, 'd, KeyTag<H2>>,
    {
        self.try_report(handler, context, listener, failures::Close, terminal)
    }

    pub fn try_report<H: Handler, C: executor::Build, R>(
        self,
        handler: H,
        context: C,
        listener: Listener,
        report: R,
        terminal: fn(&dyn std::fmt::Debug) -> !,
    ) -> Result<Vec<Reclaimed>, Error>
    where
        for<'a, 'd> App<'d, KeyTag<H2>, run::Service<'a, direct::Policy<H, active::Entry<'a>>>, wire::Identity, R>:
            Application<'d, KeyTag<H2>, Wire = wire::Identity>
                + Runtime<'d, 'd, KeyTag<H2>>,
    {
        let bank = Bank::try_new(self.connections.count(), self.limits).map_err(Error::Bank)?;
        let app = Plan::new(handler, &bank, mode::Direct).report(report);
        let plan = self.h2::<KeyTag<H2>>().map_err(Error::Config)?.with_bound(listener);
        let layout = Needs::from_tree(&plan)
            .and_then(|needs| needs.apply_to(settings::Config::for_profile::<timing::Throughput>()))
            .map_err(Error::Layout)?;
        let mut reports = Reports::<_>::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let mut attempt = Attempt::new();
        let mut teardown = Teardown::default();
        let mut finish = Completion::new();
        let generation = match context.try_build(&mut attempt, layout) {
            Ok(generation) => generation,
            Err(cause) => terminal(&("driver", cause.kind())),
        };
        let outcome = executor::enter(
            generation,
            &mut teardown,
            (),
            dope_test::scope::Run::new(|_, mut session| {
                let mut watch = listener::Watch::new();
                let completed = {
                    let (watch, wait) = watch.split();
                    let native = Self::bind(plan, app, watch, &mut session.driver())
                        .map_err(lending::Error::Build)?;
                    match session.admit(None) {
                        Ok(session) => session.drive_until(dope::manifold::app::Host::new(native), wait),
                        Err(failed) => failed.complete(),
                    }
                };
                watch.finish(completed.finish(&mut finish))
            }),
            |event| reports.push(event),
        );
        match &outcome {
            Ok(Ok(Ok(_))) => {}
            Ok(Ok(Err(cause))) => terminal(&("gRPC execution", cause)),
            Ok(Err(lending::Error::Build(cause))) => terminal(&("gRPC construction", cause)),
            Ok(Err(lending::Error::Run(cause))) => terminal(&("gRPC session", cause.cause())),
            Err(cause) => terminal(&("gRPC native retirement", cause.cause())),
        }
        drop(outcome);
        reports.into_events().map_err(Error::Reclaim)
    }
}

pub struct Diagnostic<'a> {
    pub reports: &'a std::cell::Cell<usize>,
    pub observed: &'a std::cell::Cell<Option<
        sark_h2::server::app::Error<sark_grpc::server::runtime::run::Failure>,
    >>,
}

impl<O> sark_h2::server::app::Response<O> for Diagnostic<'_> {}

impl<O> sark_h2::server::app::Diagnostic<sark_grpc::server::runtime::run::Failure, O>
    for Diagnostic<'_>
{
    fn diagnostic(
        &mut self,
        _: O,
        cause: sark_h2::server::app::Error<sark_grpc::server::runtime::run::Failure>,
    ) {
        self.observed.set(Some(cause));
        self.reports.set(self.reports.get() + 1);
    }
}

impl<'d> sark_h2::server::runtime::app::Fault<
    'd, wire::Identity, sark_grpc::server::runtime::run::Failure,
    KeyTag<H2>, sark_h2::server::runtime::Build<sark_grpc::server::runtime::state::Error>,
> for Diagnostic<'_> {}

pub struct Rejected<'a>(pub &'a std::cell::Cell<usize>);

impl<O> sark_h2::server::app::Response<O> for Rejected<'_> {}

impl<O> sark_h2::server::app::Diagnostic<sark_grpc::server::runtime::run::Failure, O>
    for Rejected<'_>
{
    fn diagnostic(
        &mut self,
        _: O,
        cause: sark_h2::server::app::Error<sark_grpc::server::runtime::run::Failure>,
    ) {
        assert!(matches!(
            cause,
            sark_h2::server::app::Error::Connection(
                sark_h2::conn::Error::HeaderEncode(sark_h2::hpack::encode::fields::Error::List {
                    used: 0, name: 7, value: 3, limit: 1,
                })
            )
        ));
        self.0.set(self.0.get() + 1);
    }
}

impl<'d> sark_h2::server::runtime::app::Fault<
    'd, wire::Identity, sark_grpc::server::runtime::run::Failure,
    KeyTag<H2>, sark_h2::server::runtime::Build<sark_grpc::server::runtime::state::Error>,
> for Rejected<'_> {}
