use std::{net::SocketAddr, time::Duration};

use dope::{
    core::driver::route::{KeyTag, table::conn},
    core::executor,
    manifold::app::receive,
    runtime::shutdown,
};
use sark_fiber::{Config, Throughput, server::Serve};
use sark_h1::server::{listener, run};

use crate::worker;

pub(super) const CONNECTIONS: usize = 1024;
pub(super) type Plan = run::Plan<KeyTag<0>, KeyTag<1>, Throughput>;
pub(super) type Error = worker::Error;

pub(super) fn plan(bind: SocketAddr) -> Plan {
    listener::Config::tcp(
        bind,
        conn::Capacity::fixed::<CONNECTIONS>(),
        Duration::from_secs(10),
    )
    .plan()
}

pub(super) fn serve<A, C>(
    plan: Plan,
    context: C,
    tasks: usize,
) -> Result<shutdown::Requested<C::Shutdown>, Error>
where
    A: Serve<(), Config = Config, Input = receive::Coupled>,
    C: executor::Build,
{
    let (result, output) = A::serve_observed(
        plan,
        context,
        (),
        Config::new(tasks),
        worker::Output::default(),
    );
    worker::finish_run(result, output)
}
