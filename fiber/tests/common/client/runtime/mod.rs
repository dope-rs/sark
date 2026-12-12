use dope::core::{BranchError, client::Provider};
use dope::core::driver::{
    life::domain, route::KeyTag, schedule::clock, settings, settings::claim::Needs,
};
use dope::core::executor::Build;
use dope::manifold::app::creation;
use dope::manifold::network::{client::topology::plan, wire};
use dope::manifold::timing::Balanced;
use dope_test::fibers;
use o3::{alloc, base::cell::region::Seed, buffer::resident, mem::credit};
use sark_client::{
    channel::{self, dynamic},
    config::{self, report::Class},
};
use std::{convert::Infallible, fmt::Debug, mem, time::Duration};

type Handle<'app, 'd, C> = <C as Provider<'d>>::Client<'app>;
const MAX_CONNECTIONS: usize = u32::MAX as usize;

fn topology<W: wire::Spec, F: Class>(
    http: &channel::Plan<KeyTag<0>, W, F>,
    backoff: (Duration, Duration),
) -> Result<(plan::Plan<KeyTag<0>, MAX_CONNECTIONS>, settings::Config), config::Error> {
    let plan = http.plan(backoff.0, backoff.1)?;
    let layout = Needs::from_tree(&(http, &plan))
        .and_then(|needs| needs.resolve::<Balanced>())
        .map_err(config::Error::ConnectorClaim)?;
    Ok((plan, layout))
}

fn diagnostic(cause: impl Debug) -> String {
    format!("{cause:?}")
}

fn executor<C: Build>(
    source: C,
    layout: settings::Config,
    place: &mut domain::Place<C::Shutdown>,
) -> Result<domain::Generation<'_, C::Shutdown>, String> {
    source
        .try_build(layout, place)
        .map_err(|error| diagnostic(error.kind()))
}

#[derive(Debug)]
pub enum Failure {
    Host(alloc::Exhausted),
    Config(config::Error),
    Clock(clock::Range),
    Port(creation::Error),
    DynamicPort(dynamic::CreateError),
    Connector(creation::Error),
}

impl Failure {
    pub fn exhaust(
        domain: &mut resident::Domain,
    ) -> Result<(), BranchError<resident::Reuse, credit::Error>> {
        Seed::scope(domain, |seed, domain| {
            let budget = domain.try_budget(1, seed).map_err(BranchError::First)?;
            let charge = budget.any().try_charge(1).map_err(BranchError::Second)?;
            mem::forget(charge);
            Ok(())
        })
    }
}

type Native<T, Q> = Result<T, domain::Error<Infallible, T, Q>>;

fn completed<T: Debug, E: Debug, Q>(native: Native<Result<T, E>, Q>) -> Result<T, String> {
    native
        .map_err(|error| diagnostic((error.failure(), error.output())))?
        .map_err(diagnostic)
}

pub mod calls;
pub mod origins;

pub mod pools;

pub mod peer;

pub mod tls;

/// Failure while waiting for an HTTP endpoint.
#[derive(Debug)]
pub enum WaitError {
    Drive(fibers::Run),
    Connector(sark_client::Error),
}

pub mod cases;

pub mod sockets;

pub mod server;
