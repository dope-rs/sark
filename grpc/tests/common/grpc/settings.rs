use std::{cell::Cell, convert::Infallible, fmt, net};

use dope::core::driver::life::creation::Cause;
use dope::core::driver::route::{FrameworkTag, Identity, KeyTag, Tag, kind, table::conn};
use dope::core::driver::settings::{self, claim::Needs, errors};
use dope::core::executor::{
    self,
    session::{self, Session},
};
use dope::core::io::{
    Reclaimed,
    socket::{self, Listener, option},
};
use dope::manifold;
use dope::manifold::app::env::quota;
use dope::manifold::network::listener::{ExecutionError, config::Flights};
use dope::manifold::network::{listener, wire};
use dope::manifold::timing;
use dope::net::tcp;
use dope::runtime::random::HashState;
use dope_test::reclaim::{self, Reports};
use o3::{alloc, buffer::segments};
use sark_grpc::server::{
    Bank,
    config::Limits,
    runtime::{run, state},
};
use sark_h2::conn::config;
use sark_h2::server::{
    self,
    app::{self, Fault},
    runtime::{self, app::App},
};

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

    pub fn try_h2<ID: Identity>(&self) -> Result<runtime::Plan<ID>, server::ConfigError> {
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

    pub fn try_serve<C: executor::Build, R>(
        self,
        bank: &Bank,
        context: C,
        listener: Listener,
        report: R,
        finish: impl for<'cause> FnOnce(
            Result<
                Result<
                    session::Result<
                        Result<(), ExecutionError>,
                        <C::Shutdown as executor::Startup>::Error,
                    >,
                    manifold::BuildError<config::Error>,
                >,
                Cause<'cause, &'cause Infallible>,
            >,
        ),
    ) -> Result<Vec<Reclaimed>, Error>
    where
        for<'d> R:
            Fault<'d, wire::Identity, run::Failure, KeyTag<H2>, runtime::Build<state::Error>>,
    {
        let plan = self
            .try_h2::<KeyTag<H2>>()
            .map_err(Error::Config)?
            .with_bound(listener);
        let layout = Needs::from_tree(&plan)
            .and_then(|needs| needs.apply_to(settings::Config::for_profile::<timing::Throughput>()))
            .map_err(Error::Layout)?;
        let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        context.run(
            layout,
            (),
            (plan, bank, report),
            &mut reports,
            |(plan, bank, report), _, core| {
                use crate::common::grpc::session;

                let (install, protocol) = plan.into_install(wire::Identity);
                let app = App::<
                    KeyTag<H2>,
                    _,
                    wire::Identity,
                    R,
                    segments::raw::Data<'_, (), Infallible>,
                    (),
                    session::App,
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
                    Session::run(core, native, |app| {
                        app.drive_until(wait).map(|exit| exit.map_continue(|_| ()))
                    })
                };
                Ok::<_, manifold::BuildError<_>>(watch.finish(result))
            },
            finish,
        );
        reports.into_events().map_err(Error::Reclaim)
    }
}

pub struct Diagnostic<'a> {
    pub reports: &'a Cell<usize>,
    pub observed: &'a Cell<Option<app::Error<run::Failure>>>,
}

impl<O> app::Response<O> for Diagnostic<'_> {
    type Target = Infallible;

    fn response<E: fmt::Debug + ?Sized>(target: &mut Infallible, _: O, _: &E) {
        match *target {}
    }
}

impl<O> app::Diagnostic<run::Failure, O> for Diagnostic<'_> {
    fn diagnostic(&mut self, _: O, cause: app::Error<run::Failure>) {
        self.observed.set(Some(cause));
        self.reports.set(self.reports.get() + 1);
    }
}

impl<'d> Fault<'d, wire::Identity, run::Failure, KeyTag<H2>, runtime::Build<state::Error>>
    for Diagnostic<'_>
{
}
