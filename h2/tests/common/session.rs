use std::{convert::Infallible, fmt, io, net, time::Duration};

use dope::core::driver::life::creation::Cause;
use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::errors;
use dope::core::executor::{self, session::Session};
use dope::core::io::socket::Listener;
use dope::core::topology::lending;
use dope::manifold;
use dope::manifold::network::listener::handler::failures;
use dope::manifold::network::{listener, wire};
use dope::manifold::timing;
use dope::runtime::random::HashState;
use dope_test::reclaim;
use sark_h2::conn::config;
use sark_h2::server::{
    self,
    app::raw::Spec,
    runtime::{self, app::App},
};

pub trait Serve<R, C: executor::Build> {
    fn try_serve<F>(
        self,
        route: R,
        context: C,
        listener: Listener,
        finish: F,
    ) -> Result<reclaim::Reports<1>, errors::Claim>
    where
        F: for<'e> FnOnce(
            Result<
                Result<
                    Result<(), listener::ExecutionError>,
                    lending::Error<
                        manifold::BuildError<config::Error>,
                        Result<(), listener::ExecutionError>,
                        <C::Shutdown as executor::Startup>::Error,
                    >,
                >,
                Cause<'e, &'e Infallible>,
            >,
        );
}

impl<R, C, const ROUTE: u8> Serve<R, C> for runtime::Plan<KeyTag<ROUTE>>
where
    R: for<'d> Spec<'d, KeyTag<ROUTE>, Config = server::Config>,
    C: executor::Build<Shutdown: executor::Startup<Error: fmt::Debug>>,
    for<'d> <R as Spec<'d, KeyTag<ROUTE>>>::Build: fmt::Debug,
{
    fn try_serve<F>(
        self,
        route: R,
        context: C,
        listener: Listener,
        finish: F,
    ) -> Result<reclaim::Reports<1>, errors::Claim>
    where
        F: for<'e> FnOnce(
            Result<
                Result<
                    Result<(), listener::ExecutionError>,
                    lending::Error<
                        manifold::BuildError<config::Error>,
                        Result<(), listener::ExecutionError>,
                        <C::Shutdown as executor::Startup>::Error,
                    >,
                >,
                Cause<'e, &'e Infallible>,
            >,
        ),
    {
        let plan = self.with_bound(listener);
        let layout = Needs::from_tree(&plan)?
            .apply_to(settings::Config::for_profile::<timing::Throughput>())?;
        let mut reports =
            reclaim::Reports::<1>::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        context.run(
            layout,
            (),
            (plan, route),
            &mut reports,
            |(plan, route), _, session| {
                let (install, protocol) = plan.into_install(wire::Identity);
                let app = App::try_sync(route, protocol, failures::Close)
                    .map_err(manifold::BuildError::Factory)
                    .map_err(lending::Error::Build)?;
                let hash = HashState::new(&session.driver(), listener::Domain::for_listener(ROUTE));
                let prepared = install
                    .prepare(hash, &mut session.driver())
                    .map_err(manifold::BuildError::Create)
                    .map_err(lending::Error::Build)?;
                let mut watch = listener::Watch::new();
                let result = {
                    let (watch, wait) = watch.split();
                    let native = prepared
                        .build(app, watch, &mut session.driver())
                        .map_err(manifold::BuildError::Create)
                        .map_err(lending::Error::Build)?;
                    Session::run_for(session, native, Duration::from_secs(2), |app| {
                        app.drive_until(wait).map(|exit| exit.map_continue(|_| ()))
                    })
                };
                watch.finish(result).map_err(lending::Error::Run)
            },
            finish,
        );
        Ok(reports)
    }
}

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
