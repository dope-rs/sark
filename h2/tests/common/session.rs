use std::{io, net, time::Duration};

use dope::core::driver::life::creation::Attempt;
use dope::core::driver::life::domain::Teardown;
use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::errors;
use dope::core::io::socket::Listener;
use dope::manifold;
use dope::manifold::network::{listener, wire};
use dope::manifold::network::listener::handler;
use dope::manifold::timing;
use dope::manifold::network::wire::domain;
use dope::runtime::executor;
use dope::runtime::executor::session::Completion;
use dope::runtime::random::HashState;
use dope::runtime::topology::lending;
use dope_test::reclaim;
use sark_h2::server::{runtime::{self, app::App}, service::{self, Handler}, sync};

pub trait Serve: Handler + Sized {
    fn try_serve<C: executor::Build, const ROUTE: u8>(
        self,
        plan: runtime::Plan<KeyTag<ROUTE>>,
        context: C,
        listener: Listener,
        terminal: fn(&dyn std::fmt::Debug) -> !,
    ) -> Result<reclaim::Reports<1>, errors::Claim>
    where
        for<'d> App<'d, KeyTag<ROUTE>, sync::Route<service::Route<Self>>>:
            handler::Application<'d, KeyTag<ROUTE>, Wire = wire::Identity>
                + handler::Runtime<'d, 'd, KeyTag<ROUTE>>,
    {
        let plan = plan.with_bound(listener);
        let layout = Needs::from_tree(&plan)?
            .apply_to(settings::Config::for_profile::<timing::Throughput>())?;
        let mut reports = reclaim::Reports::<1>::new(
            layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE],
        );
        let mut attempt = Attempt::new();
        let mut teardown = Teardown::default();
        let mut finish = Completion::new();
        let generation = match context.try_build(&mut attempt, layout) {
            Ok(generation) => generation,
            Err(cause) => terminal(&("driver", cause.kind())),
        };
        let outcome = executor::enter(
            generation, &mut teardown, (),
            dope_test::scope::Run::new(|_, mut session| {
                let (install, protocol) = plan.into_install(domain::Local::new(wire::Identity));
                let app = App::<KeyTag<ROUTE>, _, wire::Identity>::try_sync(
                    service::Route::new(self), protocol, handler::failures::Close,
                )
                .map_err(manifold::BuildError::Factory)
                .map_err(lending::Error::Build)?;
                let hash = HashState::new(&session.driver(), listener::Domain::for_listener(ROUTE));
                let prepared = install.prepare(hash, &mut session.driver())
                    .map_err(manifold::BuildError::Create).map_err(lending::Error::Build)?;
                let mut watch = listener::Watch::new();
                let completed = {
                    let (watch, wait) = watch.split();
                    let native = prepared.build(app, watch, &mut session.driver())
                        .map_err(manifold::BuildError::Create).map_err(lending::Error::Build)?;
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
            Ok(Ok(Err(cause))) => terminal(&("H2 execution", cause)),
            Ok(Err(lending::Error::Build(cause))) => terminal(&("H2 construction", cause)),
            Ok(Err(lending::Error::Run(cause))) => terminal(&("H2 session", cause.cause())),
            Err(cause) => terminal(&("H2 native retirement", cause.cause())),
        }
        drop(outcome);
        Ok(reports)
    }
}

impl<H: Handler> Serve for H {}

pub trait Connect {
    fn try_connect(self, timeout: Duration) -> io::Result<net::TcpStream>;
}

impl Connect for net::SocketAddr {
    fn try_connect(self, timeout: Duration) -> io::Result<net::TcpStream> {
        let socket = net::TcpStream::connect(self)?;
        socket.set_nodelay(true)?;
        socket.set_read_timeout(Some(timeout))?;
        Ok(socket)
    }
}
