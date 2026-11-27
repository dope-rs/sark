use std::{net::SocketAddr, time::Duration};

use dope::{
    core::{
        BranchError,
        driver::{
            life::{creation, domain as generation},
            route::{KeyTag, table::conn},
            settings::errors::Claim,
        },
    },
    manifold::app::receive,
    core::{executor::{self, session::Completion}}, runtime::{shutdown},
};
use sark_fiber::{Config, Throughput, server::Serve};
use sark_h1::server::{listener, run};

use crate::worker;

pub(super) const CONNECTIONS: usize = 1024;
pub(super) type Plan = run::Plan<KeyTag<0>, KeyTag<1>, Throughput>;
pub(super) type Error = BranchError<BranchError<run::prepare::Error, Claim>, worker::Error>;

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
    let mut output = worker::Output::default();
    let mut attempt = creation::Attempt::new();
    let mut teardown = generation::Teardown::default();
    let mut completion = Completion::new();
    let result = A::serve(
        plan, context, (), Config::new(tasks),
        &mut attempt, &mut teardown, &mut completion, &mut output,
    ).map_err(Error::First)?;
    worker::finish_run(result, &mut output).map_err(Error::Second)
}
