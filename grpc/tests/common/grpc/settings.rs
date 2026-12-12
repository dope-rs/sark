use dope_test::harness::Executor;
use std::{cell::Cell, fmt, net};

use crate::common::grpc::session::App;
use dope::core::driver::route::{FrameworkTag, Identity, KeyTag, Tag, kind, table::conn::Capacity};
use dope::core::driver::settings::{self, claim::Needs, errors};
use dope::core::executor::{self, session::OBSERVE};
use dope::core::io::socket::{self, Listener, option};
use dope::manifold;
use dope::manifold::app::env::quota;
use dope::manifold::network::listener::config::Flights;
use dope::manifold::network::listener::conn::Id;
use dope::manifold::network::wire::{open, terminal};
use dope::manifold::network::{listener, wire};
use dope::manifold::timing;
use dope::net::tcp;
use dope::runtime::random::HashState;
use dope_test::reclaim::{self, Reports};
use o3::alloc;
use sark_core::life::session::report::{Cause, Event, Report, Scope, Sink};
use sark_grpc::server::{Bank, config::Limits, runtime::state};
use sark_h2::conn;
use sark_h2::server::{self, app::link, runtime};
use sark_h2::stream::Key;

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
    pub connections: Capacity,
    pub backlog: socket::Backlog,
    pub limits: Limits,
}

impl Settings {
    pub fn new(bind: net::SocketAddr, limits: Limits) -> Self {
        Self {
            bind,
            connections: Capacity::fixed::<4>(),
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
                transport: socket::Config::for_tcp(Some(socket::Reuse::Port), None),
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
        context: C,
        listener: Listener,
        report: R,
    ) -> Result<(), Error>
    where
        <C::Shutdown as executor::Startup>::Error: fmt::Debug,
        for<'d> R: Report<
                Id<'d, KeyTag<H2>>,
                Key,
                conn::Error,
                Sink: link::Wire<'d, wire::Identity, KeyTag<H2>, runtime::Build<state::Error>>,
            >,
    {
        let bank =
            Bank::<App>::try_new(self.connections.count(), self.limits).map_err(Error::Bank)?;
        let plan = self
            .try_h2::<KeyTag<H2>>()
            .map_err(Error::Config)?
            .with_bound(listener);
        let layout = Needs::from_tree(&plan)
            .and_then(|needs| needs.apply_to(settings::Config::for_profile::<timing::Throughput>()))
            .map_err(Error::Layout)?;
        let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let native = Executor(context, layout).try_run(
            &mut reports,
            |core, domains, seed| {
                let bank = &bank;
                use sark_h2::server::runtime::app::App;

                let (install, protocol) = plan.into_install(wire::Identity);
                let app =
                    App::plain(bank, protocol, report).map_err(manifold::BuildError::Factory)?;
                let hash = HashState::new(core.driver(), listener::Domain::for_listener(H2));
                let prepared = install
                    .prepare(hash, core.driver(), seed.split().1.split().1.rank::<H2>())
                    .map_err(manifold::BuildError::Create)?;
                let mut watch = listener::Watch::new();
                let result = {
                    let (watch, wait) = watch.split();
                    let native = prepared
                        .build(app, watch, core.driver(), domains)
                        .map_err(manifold::BuildError::Create)?;
                    OBSERVE.run(core, native, (), |app| {
                        app.drive_until((), wait)
                            .map(|exit| exit.map_continue(|_| ()))
                    })
                };
                Ok::<_, manifold::BuildError<_>>(watch.finish(result))
            },
        );
        assert!(matches!(&native, Ok(Ok(Ok((Ok(()), None))))), "{native:?}");
        let retired = reports.into_events().map_err(Error::Reclaim)?;
        assert!(
            retired.is_empty(),
            "unexpected server retirement: {retired:?}"
        );
        Ok(())
    }
}

pub struct Diagnostic<'a, F> {
    pub reports: &'a Cell<usize>,
    pub expected: F,
    pub observed: &'a Cell<Option<bool>>,
}

impl<'d, F> Sink<Id<'d, KeyTag<H2>>, Key, conn::Error> for Diagnostic<'_, F>
where
    F: Fn(&conn::Error) -> bool,
{
    fn report<A: fmt::Debug + ?Sized>(
        &mut self,
        event: Event<'_, Id<'d, KeyTag<H2>>, Key, conn::Error, A>,
    ) {
        if let Event::Failure(Scope::Exchange(_), cause) = event {
            self.observed.set(Some(
                matches!(cause, Cause::Protocol(error) if (self.expected)(error)),
            ));
            self.reports.set(self.reports.get() + 1);
        }
    }
}

impl<'d, F> link::Wire<'d, wire::Identity, KeyTag<H2>, runtime::Build<state::Error>>
    for Diagnostic<'_, F>
{
    fn open<'w>(&mut self, cause: open::Error<'w, wire::Identity>)
    where
        'd: 'w,
    {
        match *cause.cause() {}
    }

    fn wire<'w>(&mut self, _: Id<'d, KeyTag<H2>>, cause: terminal::Error<'w, wire::Identity>)
    where
        'd: 'w,
    {
        match *cause.causes().0 {}
    }

    fn construction(&mut self, _: runtime::Build<state::Error>) {
        self.observed.set(Some(false));
    }
}
