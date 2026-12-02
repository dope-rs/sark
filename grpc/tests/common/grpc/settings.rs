use std::net;

use dope::core::driver::route::{FrameworkTag, Identity, KeyTag, Tag, kind, table::conn};
use dope::core::driver::settings::{self, claim::Needs, errors};
use dope::core::executor;
use dope::core::io::{
    Reclaimed,
    socket::{self, Listener, option},
};
use dope::manifold;
use dope::manifold::app::env::quota;
use dope::manifold::network::listener::{config::Flights, handler::failures};
use dope::manifold::network::{listener, wire};
use dope::manifold::timing;
use dope::net::tcp;
use dope::runtime::random::HashState;
use dope_test::reclaim::{self, Reports};
use o3::alloc;
use sark_grpc::server::{Bank, config::Limits};
use sark_h2::server::{self, runtime, runtime::app::App};

use super::session::App as Service;

const H2: u8 = 0;

#[derive(Debug)]
pub enum Error {
    Bank(alloc::Error),
    Config(server::ConfigError),
    Layout(errors::Claim),
    Reclaim(reclaim::Error),
}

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

    pub fn try_serve_on<C: executor::Build>(
        self,
        bank: &Bank,
        context: C,
        listener: Listener,
    ) -> Result<Vec<Reclaimed>, Error>
    where
        <C::Shutdown as executor::Startup>::Error: std::fmt::Debug,
    {
        self.try_report(bank, context, listener, failures::Close)
    }

    pub fn try_report<C: executor::Build, R>(
        self,
        bank: &Bank,
        context: C,
        listener: Listener,
        report: R,
    ) -> Result<Vec<Reclaimed>, Error>
    where
        <C::Shutdown as executor::Startup>::Error: std::fmt::Debug,
        for<'d> R: runtime::app::Fault<
                'd,
                wire::Identity,
                sark_grpc::server::runtime::run::Failure,
                KeyTag<H2>,
                runtime::Build<sark_grpc::server::runtime::state::Error>,
            >,
    {
        let plan = self
            .h2::<KeyTag<H2>>()
            .map_err(Error::Config)?
            .with_bound(listener);
        let layout = Needs::from_tree(&plan)
            .and_then(|needs| needs.apply_to(settings::Config::for_profile::<timing::Throughput>()))
            .map_err(Error::Layout)?;
        let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let generation = match context.try_build(layout) {
            Ok(generation) => generation,
            Err(cause) => Err(cause.kind()).expect("gRPC driver"),
        };
        let outcome = generation.run(
            (),
            (plan, bank, report),
            |(plan, bank, report), _, core| {
                let (install, protocol) = plan.into_install(wire::Identity);
                let app = App::<
                    KeyTag<H2>,
                    _,
                    wire::Identity,
                    R,
                    o3::buffer::segments::raw::Data<'_, (), core::convert::Infallible>,
                    (),
                    Service,
                >::new(bank, protocol, report)
                .map_err(manifold::BuildError::Factory)?;
                let hash = HashState::new(&core.driver(), listener::Domain::for_listener(H2));
                let prepared = install
                    .prepare(hash, &mut core.driver())
                    .map_err(manifold::BuildError::Create)?;
                let mut watch = listener::Watch::new();
                let result = {
                    let (watch, wait) = watch.split();
                    let native = prepared
                        .build(app, watch, &mut core.driver())
                        .map_err(manifold::BuildError::Create)?;
                    core.with_app(native, |app| app.drive_until(wait))
                };
                Ok::<_, manifold::BuildError<_>>(watch.finish(result))
            },
            &mut reports,
        );
        let result = outcome
            .as_ref()
            .map_err(|cause| cause.cause())
            .expect("gRPC native retirement");
        let result = result.as_ref().expect("gRPC installation");
        let result = result
            .as_ref()
            .map_err(|cause| cause.cause())
            .expect("gRPC session");
        result.as_ref().expect("gRPC execution");
        drop(outcome);
        reports.into_events().map_err(Error::Reclaim)
    }
}

pub struct Diagnostic<'a> {
    pub reports: &'a std::cell::Cell<usize>,
    pub observed: &'a std::cell::Cell<
        Option<sark_h2::server::app::Error<sark_grpc::server::runtime::run::Failure>>,
    >,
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

impl<'d>
    sark_h2::server::runtime::app::Fault<
        'd,
        wire::Identity,
        sark_grpc::server::runtime::run::Failure,
        KeyTag<H2>,
        sark_h2::server::runtime::Build<sark_grpc::server::runtime::state::Error>,
    > for Diagnostic<'_>
{
}
