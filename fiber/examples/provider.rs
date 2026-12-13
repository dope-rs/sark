use dope::{
    core::{
        BranchError,
        client::provider::Failure,
        driver::{life::domain, settings::Resource},
        executor::{Build as _, Requested, Startup},
    },
    manifold::network::listener::ExecutionError,
    runtime::process::{Context, Shutdown},
};
use sark_core::http::field::date::Clock;
use sark_fiber::{KeyTag, Throughput, server::Build};
use sark_h1::server::run::{Plan, prepare};

type Ready<'p, Q, E> = Result<
    (Clock, domain::Generation<'p, Q>),
    Failure<'p, Build<E>, Requested<Q>, &'p ExecutionError, <Q as Startup>::Error, Q>,
>;

pub(super) fn prepare<'p, 'run, E>(
    plan: &Plan<KeyTag<0>, KeyTag<1>, Throughput>,
    provider: &impl Resource,
    context: Context<'run>,
    place: &'p mut domain::Place<Shutdown<'run>>,
) -> Ready<'p, Shutdown<'run>, E> {
    let clock = Clock::new().map_err(|cause| {
        Failure::Build(Build::Prepare(BranchError::First(prepare::Error::Date(
            cause,
        ))))
    })?;
    let layout = plan
        .layout(&(provider, plan))
        .map_err(|cause| Failure::Build(Build::Prepare(BranchError::Second(cause))))?;
    Ok((
        clock,
        context.try_build(layout, place).map_err(Failure::Create)?,
    ))
}
