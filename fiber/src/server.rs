use dope::core::dope_sys::io::reactor::event;
use std::{convert::Infallible, mem::MaybeUninit};

use dope::core::driver::{
    life,
    route::{Identity, KeyTag},
    settings,
    settings::errors,
};
use dope::core::executor::{self, Requested, Startup, session::Shutdown};
use dope::core::{BranchError, client::provider::Failure, driver::life::domain};

use dope::core::topology::lending;
use dope::manifold;
use dope::manifold::app::{env::quota, receive};
use dope::manifold::network::conn::pool::change;
use dope::manifold::network::listener::{ExecutionError, native};
use dope::manifold::network::wire;
use dope::manifold::timing;
use dope::net::{Listen, tcp::Tcp};
use o3::base::cell::region::Seed;
use sark_core::http::field::date;
use sark_h1::server::{
    deadline::policies,
    listener::{bind, failure},
    run::{Plan, prepare},
};

#[derive(Debug)]
pub enum Build<P> {
    Prepare(BranchError<prepare::Error, errors::Claim>),
    Wire(P),
    Listener(manifold::BuildError<bind::Error>),
}

type Execution<Q, E, X = ExecutionError> = Result<
    (Result<Requested<Q>, X>, Option<Shutdown>),
    lending::Error<Build<E>, Infallible, <Q as Startup>::Error>,
>;

type Outcome<'p, Q> = Result<
    Requested<Q>,
    Failure<'p, Build<Infallible>, Requested<Q>, &'p ExecutionError, <Q as Startup>::Error, Q>,
>;

type InputPlan<ID, Date, P, N, T> =
    Plan<ID, Date, P, receive::Delivery<receive::Borrowed, false, true>, policies::Input, N, T>;

pub trait Serve<S, N: native::Listen<T> = native::Fixed, T: Listen<Prepared: quota::Family> = Tcp>:
    Sized
{
    type Config;
    type Input: receive::Resources;

    fn plan<ID: Identity, Date: Identity, P: settings::Profile + timing::Policy>(
        plan: InputPlan<ID, Date, P, N, T>,
    ) -> Plan<ID, Date, P, Self::Input, policies::Input, N, T>;

    fn run<'a, 'w, 'c, 'env: 'd, 'd: 'w + 'a + 'c, W, ID, Date, P, Wire, D, Q, Report, E>(
        state: &'a S,
        config: Self::Config,
        plan: Plan<ID, Date, P, Self::Input, D, N, T>,
        wire: Wire,
        clock: &'c date::Clock,
        core: &mut life::Core<'env, 'd, Q, Report>,
        grant: (
            &'d mut <Self::Input as receive::Resources>::Domains,
            Seed<'d, ID::Path>,
        ),
    ) -> Execution<Q, E>
    where
        W: wire::Spec + 'd,
        ID: Identity + 'd,
        Date: Identity,
        P: settings::Profile + timing::Policy,
        Wire: change::Prepare<'w, 'd, ID, W>,
        D: policies::Policy<'d, ID>,
        Q: Startup,
        Report: event::Report<Event = crate::Reported>,
        S: failure::Policy<W>;
}

pub struct Place<'p, Q: Startup> {
    place: domain::Place<Q>,
    close: MaybeUninit<domain::Error<Infallible, Execution<Q, Infallible, &'p ExecutionError>, Q>>,
    failure: Option<ExecutionError>,
}

impl<Q: Startup> Default for Place<'_, Q> {
    fn default() -> Self {
        Self {
            place: domain::Place::default(),
            close: MaybeUninit::uninit(),
            failure: None,
        }
    }
}

impl<'p, Q: Startup> Place<'p, Q> {
    pub fn retain<E>(
        result: Execution<Q, E>,
        failure: &mut Option<ExecutionError>,
    ) -> Execution<Q, E, &ExecutionError> {
        let (output, shutdown) = result?;
        Ok((output.map_err(|error| &*failure.insert(error)), shutdown))
    }

    pub fn run<A, S, C, T>(
        &'p mut self,
        plan: InputPlan<KeyTag<0>, KeyTag<1>, crate::Throughput, native::Fixed, T>,
        context: C,
        state: S,
        config: A::Config,
        report: &mut impl event::Report<Event = crate::Reported>,
    ) -> Outcome<'p, Q>
    where
        A: Serve<S, native::Fixed, T>,
        C: executor::Build<Shutdown = Q>,
        T: Listen<Prepared: quota::Family>,
    {
        let Self {
            place,
            close,
            failure,
        } = self;
        let (plan, clock, layout) = A::plan(plan)
            .prepare()
            .map_err(|cause| Failure::Build(Build::Prepare(cause)))?;
        let native = context.try_build(layout, place).map_err(Failure::Create)?;
        let result = native.run(
            (),
            (state, config, plan, failure),
            |(state, config, plan, failure), _storage, core, domains, root| {
                let result = A::run(
                    &state,
                    config,
                    plan,
                    wire::Identity,
                    &clock,
                    core,
                    (domains, root.split().1.split().1.rank::<0>()),
                );
                Self::retain(result, failure)
            },
            report,
        );
        Failure::resolve(result, close)
    }
}
