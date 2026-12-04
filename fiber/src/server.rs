use dope::core::dope_sys::io::reactor::event;
use std::convert::Infallible;

use dope::core::BranchError;
use dope::core::client::provider;
use dope::core::driver::{life, route::Identity, settings, settings::errors, storage};
use dope::core::executor::{self, Requested};

use dope::core::topology::lending;
use dope::manifold;
use dope::manifold::app::receive;
use dope::manifold::network::conn::pool::change;
use dope::manifold::network::listener;
use dope::manifold::network::wire::{self, domain};
use dope::manifold::timing;
use sark_h1::server::{
    date,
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

pub trait Serve<S>: Sized {
    type Config;
    type Input: receive::Resources;

    fn plan<ID: Identity, Date: Identity, P: settings::Profile + timing::Policy>(
        plan: Plan<ID, Date, P>,
    ) -> Plan<ID, Date, P, Self::Input>;

    fn run<'a, 'w, 'c, 'env: 'd, 'd: 'w + 'a + 'c, W, ID, Date, P, Wire, D, Q, Report, E>(
        state: &'a S,
        config: Self::Config,
        plan: Plan<ID, Date, P, Self::Input, D>,
        wire: Wire,
        clock: &'c date::Clock,
        core: &mut life::Core<'env, 'd, Q, Report>,
    ) -> Result<
        Result<Requested<Q>, listener::ExecutionError>,
        lending::Error<Build<E>, Result<Requested<Q>, listener::ExecutionError>, Q::Error>,
    >
    where
        W: wire::Spec + 'd,
        ID: Identity + 'd,
        Date: Identity,
        P: settings::Profile + timing::Policy,
        Wire: change::Prepare<'w, 'd, ID, W>,
        D: policies::Policy<'d, ID>,
        Q: executor::Startup,
        Report: event::Report<Event = crate::Reported>,
        S: failure::Policy<W>;

    fn serve<ID, Date, P, C, Report>(
        plan: Plan<ID, Date, P>,
        context: C,
        state: S,
        config: Self::Config,
        report: &mut Report,
    ) -> Result<
        Requested<C::Shutdown>,
        provider::Error<
            (
                (),
                S,
                Self::Config,
                wire::Identity,
                Plan<ID, Date, P, Self::Input>,
                date::Clock,
            ),
            Build<Infallible>,
            Requested<C::Shutdown>,
            listener::ExecutionError,
            C::Shutdown,
        >,
    >
    where
        ID: Identity,
        Date: Identity,
        P: settings::Profile + timing::Policy,
        C: executor::Build,
        Report: event::Report<Event = crate::Reported>,
    {
        let (plan, clock, layout) = Self::plan(plan)
            .prepare()
            .map_err(|cause| provider::Error::build(Build::Prepare(cause)))?;
        let native = match context.try_build(layout) {
            Ok(native) => native,
            Err(cause) => {
                return Err(provider::Error::Create {
                    operation: ((), state, config, wire::Identity, plan, clock),
                    cause,
                });
            }
        };
        provider::Error::completed(native.run(
            (),
            (state, config, wire::Identity, plan, clock),
            |(state, config, wire, plan, clock), _, core| {
                Self::run::<wire::Identity, ID, Date, P, _, _, _, _, Infallible>(
                    &state, config, plan, wire, &clock, core,
                )
            },
            report,
        ))
    }

    fn serve_with<W, B, ID, Date, P, C, Report>(
        plan: Plan<ID, Date, P>,
        wire: B,
        context: C,
        state: S,
        config: Self::Config,
        report: &mut Report,
    ) -> Result<
        Requested<C::Shutdown>,
        provider::Error<
            (
                storage::Value<domain::Owner<W, ID>>,
                S,
                Self::Config,
                B,
                Plan<ID, Date, P, Self::Input>,
                date::Clock,
            ),
            Build<B::Error>,
            Requested<C::Shutdown>,
            listener::ExecutionError,
            C::Shutdown,
        >,
    >
    where
        W: wire::Spec,
        W::Bootstrap: domain::Allocate<W> + domain::Bootstrap<W>,
        B: domain::Plan<W, ID>,
        ID: Identity,
        Date: Identity,
        P: settings::Profile + timing::Policy,
        C: executor::Build,
        Report: event::Report<Event = crate::Reported>,
        S: failure::Policy<W>,
    {
        let plan = Self::plan(plan);
        let owner = plan.owner::<W>().map_err(|cause| {
            provider::Error::build(Build::Prepare(BranchError::First(
                prepare::Error::Resource(cause),
            )))
        })?;
        let (plan, clock, layout) = plan
            .prepare()
            .map_err(|cause| provider::Error::build(Build::Prepare(cause)))?;
        let store = storage::Value::new(owner);
        let native = match context.try_build(layout) {
            Ok(native) => native,
            Err(cause) => {
                return Err(provider::Error::Create {
                    operation: (store, state, config, wire, plan, clock),
                    cause,
                });
            }
        };
        provider::Error::completed(native.run(
            store,
            (state, config, wire, plan, clock),
            |(state, config, wire, plan, clock), store, core| {
                let wire = store
                    .pinned()
                    .get_ref()
                    .bind(wire)
                    .map_err(|cause| lending::Error::Build(Build::Wire(cause)))?;
                Self::run::<W, ID, Date, P, _, _, _, _, B::Error>(
                    &state, config, plan, wire, &clock, core,
                )
            },
            report,
        ))
    }
}
