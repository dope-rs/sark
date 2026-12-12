use dope_test::harness::Executor;
use std::{convert::Infallible, fmt, io, net, time::Duration};

use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::errors;
use dope::core::executor::session::OBSERVE;
use o3::base::cell::region::Seed;
use dope::core::driver::route::Identity;
use dope::core::io::socket::Listener;
use dope::core::topology::lending;
use dope::manifold;
use dope::manifold::network::{listener, wire};
use dope::manifold::timing;
use dope::runtime::{process, random::HashState};
use dope_test::reclaim;
use sark_h2::server::{
    self, app,
    runtime::{self, app::App},
};

pub mod tls;

pub(crate) trait Select: Identity {
    fn select(root: Seed<'_, ((), ())>) -> Seed<'_, Self::Path>;
}

impl Select for KeyTag<0> {
    fn select(root: Seed<'_, ((), ())>) -> Seed<'_, Self::Path> {
        root.split().1.split().1.rank::<0>()
    }
}

impl Select for KeyTag<7> {
    fn select(root: Seed<'_, ((), ())>) -> Seed<'_, Self::Path> {
        let routes = root.split().1;
        let (routes, _) = routes.split();
        let (routes, _) = routes.split();
        let (routes, _) = routes.split();
        let (routes, _) = routes.split();
        let (routes, _) = routes.split();
        let (routes, _) = routes.split();
        let (routes, _) = routes.split();
        routes.split().1.rank::<7>()
    }
}

pub(crate) fn try_serve<R, const ROUTE: u8>(
    plan: runtime::Plan<KeyTag<ROUTE>>,
    route: R,
    context: process::Shutdown<'_>,
    listener: Listener,
) -> Result<(), errors::Claim>
where
    KeyTag<ROUTE>: Select,
    R: for<'d> app::Spec<
            'd,
            KeyTag<ROUTE>,
            Config = server::Config,
            Build: fmt::Debug,
            Due: From<Infallible>,
        >,
{
    let plan = plan.with_bound(listener);
    let layout =
        Needs::from_tree(&plan)?.apply_to(settings::Config::for_profile::<timing::Throughput>())?;
    let mut reports = reclaim::Reports::<1>::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let native = Executor(context, layout).try_run(
        &mut reports,
        |session, domains, root| {
            let (install, protocol) = plan.into_install(wire::Identity);
            let app = App::try_sync(route, protocol, ())
                .map_err(manifold::BuildError::Factory)
                .map_err(lending::Error::Build)?;
            let hash = HashState::new(session.driver(), listener::Domain::for_listener(ROUTE));
            let prepared = install
                .prepare(hash, session.driver(), KeyTag::<ROUTE>::select(root))
                .map_err(manifold::BuildError::Create)
                .map_err(lending::Error::Build)?;
            let mut watch = listener::Watch::new();
            let result = {
                let (watch, wait) = watch.split();
                let native = prepared
                    .build(app, watch, session.driver(), domains)
                    .map_err(manifold::BuildError::Create)
                    .map_err(lending::Error::Build)?;
                OBSERVE.run(session, native, Duration::from_secs(2), |app| {
                    app.drive_until((), wait)
                        .map(|exit| exit.map_continue(|_| ()))
                })
            };
            watch.finish(result).map_err(lending::Error::Run)
        },
    );
    assert!(matches!(&native, Ok(Ok((Ok(()), None)))), "{native:?}");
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
