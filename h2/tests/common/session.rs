use std::{convert::Infallible, io, net, time::Duration};

use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::errors;
use dope::core::executor;
use dope::core::io::socket::Listener;
use dope::core::topology::lending;
use dope::manifold;
use dope::manifold::network::listener::handler;
use dope::manifold::network::{listener, wire};
use dope::manifold::timing;
use dope::runtime::random::HashState;
use dope_test::reclaim;
use sark_h2::server::{
    runtime::{self, app::App},
    sync,
};

pub fn try_serve<
    R: for<'d> sync::Dispatch<'d, Cause = Infallible>,
    C: executor::Build<Shutdown: executor::Startup<Error: std::fmt::Debug>>,
    const ROUTE: u8,
>(
    route: R,
    plan: runtime::Plan<KeyTag<ROUTE>>,
    context: C,
    listener: Listener,
    terminal: fn(&dyn std::fmt::Debug) -> !,
) -> Result<reclaim::Reports<1>, errors::Claim>
where
    for<'d> App<'d, KeyTag<ROUTE>, sync::Route<R>>: handler::Application<
        'd,
        'd,
        KeyTag<ROUTE>,
        Wire = wire::Identity,
        Input = manifold::app::receive::Scoped<true>,
    >,
{
    let plan = plan.with_bound(listener);
    let layout =
        Needs::from_tree(&plan)?.apply_to(settings::Config::for_profile::<timing::Throughput>())?;
    let mut reports = reclaim::Reports::<1>::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let generation = match context.try_build(layout) {
        Ok(generation) => generation,
        Err(cause) => terminal(&("driver", cause.kind())),
    };
    let outcome = generation.run(
        (),
        (),
        |(), _, session| {
            let (install, protocol) = plan.into_install(wire::Identity);
            let app = App::<KeyTag<ROUTE>, _, wire::Identity>::try_sync(
                route,
                protocol,
                handler::failures::Close,
            )
            .map_err(manifold::BuildError::Factory)
            .map_err(lending::Error::Build)?;
            let hash = HashState::new(&session.driver(), listener::Domain::for_listener(ROUTE));
            let prepared = install
                .prepare(hash, &mut session.driver())
                .map_err(manifold::BuildError::Create)
                .map_err(lending::Error::Build)?;
            let mut watch = listener::Watch::new();
            let completed = {
                let (watch, wait) = watch.split();
                let native = prepared
                    .build(app, watch, &mut session.driver())
                    .map_err(manifold::BuildError::Create)
                    .map_err(lending::Error::Build)?;
                session.with_quiesce(native, Duration::from_secs(2), |app| {
                    app.drive_until(wait).map(|exit| exit.map_continue(|_| ()))
                })
            };
            watch.finish(completed).map_err(lending::Error::Run)
        },
        &mut reports,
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
