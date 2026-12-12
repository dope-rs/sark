use std::{fmt, io, net::SocketAddr, time::Duration};

use dope::{
    core::driver::route::{KeyTag, table::conn},
    core::executor::{self, Startup},
    manifold::app::receive,
};
use sark_fiber::{Config, Throughput, server::{Place, Serve}};
use sark_h1::server::{listener, run};

use crate::output::Output;
use dope::core::BranchError;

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
) -> Result<executor::Requested<C::Shutdown>, BranchError<Option<io::Error>, io::Error>>
where
    A: Serve<(), Config = Config, Input = receive::Delivery<receive::Borrowed, false, true>>,
    C: executor::Build,
    <C::Shutdown as Startup>::Error: fmt::Debug,
{
    let mut place = Place::default();
    let mut output = Output::default();
    let result = place.run::<A, _, _, _>(
        plan,
        context,
        (),
        Config::new(tasks),
        &mut output,
    );
    output.finish(result)
}
