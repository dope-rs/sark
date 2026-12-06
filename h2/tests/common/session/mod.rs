use std::{fmt, io, net, time::Duration};

use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::errors;
use dope::core::executor::{Build, session::OBSERVE};
use dope::core::io::socket::Listener;
use dope::core::topology::lending;
use dope::manifold;
use dope::manifold::network::listener::handler::failures;
use dope::manifold::network::{listener, wire};
use dope::manifold::timing;
use dope::runtime::{process, random::HashState};
use dope_test::reclaim;
use sark_h2::server::{
    self, app,
    runtime::{self, app::App},
};

pub mod tls;

pub(crate) fn try_serve<R, const ROUTE: u8>(
    plan: runtime::Plan<KeyTag<ROUTE>>,
    route: R,
    context: process::Shutdown<'_>,
    listener: Listener,
) -> Result<(), errors::Claim>
where
    R: for<'d> app::Spec<'d, KeyTag<ROUTE>, Config = server::Config, Build: fmt::Debug>,
{
    let plan = plan.with_bound(listener);
    let layout =
        Needs::from_tree(&plan)?.apply_to(settings::Config::for_profile::<timing::Throughput>())?;
    let mut reports = reclaim::Reports::<1>::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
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
            let hash = HashState::new(session.driver(), listener::Domain::for_listener(ROUTE));
            let prepared = install
                .prepare(hash, session.driver())
                .map_err(manifold::BuildError::Create)
                .map_err(lending::Error::Build)?;
            let mut watch = listener::Watch::new();
            let result = {
                let (watch, wait) = watch.split();
                let native = prepared
                    .build(app, watch, session.driver())
                    .map_err(manifold::BuildError::Create)
                    .map_err(lending::Error::Build)?;
                OBSERVE.run_for(session, native, Duration::from_secs(2), |app| {
                    app.drive_until(wait).map(|exit| exit.map_continue(|_| ()))
                })
            };
            watch.finish(result).map_err(lending::Error::Run)
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(()), None)))), "{native:?}"),
    );
    reports.assert_empty();
    Ok(())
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
