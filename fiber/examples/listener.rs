use std::{fmt, net::SocketAddr, time::Duration};

use dope::{
    core::driver::route::{KeyTag, table::conn},
    core::executor::{self, Startup},
    manifold::app::receive,
};
use sark_fiber::{Config, Throughput, server::Serve};
use sark_h1::server::{listener, run};

use crate::worker;

pub(super) const CONNECTIONS: usize = 1024;
pub(super) fn plan(bind: SocketAddr) -> run::Plan<KeyTag<0>, KeyTag<1>, Throughput> {
    listener::Config::tcp(
        bind,
        conn::Capacity::fixed::<CONNECTIONS>(),
        Duration::from_secs(10),
    )
    .plan()
}

pub(super) fn serve<A, C>(
    plan: run::Plan<KeyTag<0>, KeyTag<1>, Throughput>,
    context: C,
    tasks: usize,
) -> Result<executor::Requested<C::Shutdown>, worker::Error>
where
    A: Serve<(), Config = Config, Input = receive::Coupled>,
    C: executor::Build,
    <C::Shutdown as Startup>::Error: fmt::Debug,
{
    let mut output = worker::Output::default();
    let result = A::serve(plan, context, (), Config::new(tasks), &mut output);
    worker::finish_run(result, output)
}
