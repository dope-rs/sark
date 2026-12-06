use dope::core::dope_sys::io::reactor::event;
use std::convert::Infallible;

use dope::core::BranchError;
use dope::core::client::provider::{self, Diagnostic};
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

pub type Run<Q, E> = provider::Run<
    Build<E>,
    Requested<Q>,
    listener::ExecutionError,
    <Q as executor::Startup>::Error,
>;

pub type Served<'a, Q, E = Infallible> = provider::Finished<
    'a,
    Build<E>,
    Requested<Q>,
    listener::ExecutionError,
    <Q as executor::Startup>::Error,
>;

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
    ) -> Run<Q, E>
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

    fn serve<ID, Date, P, C, Report, R>(
        plan: Plan<ID, Date, P>,
        context: C,
        state: S,
        config: Self::Config,
        report: &mut Report,
        finish: impl FnOnce(&mut Report, Served<'_, C::Shutdown>) -> R,
    ) -> R
    where
        ID: Identity,
        Date: Identity,
        P: settings::Profile + timing::Policy,
        C: executor::Build,
        Report: event::Report<Event = crate::Reported>,
    {
        let (plan, clock, layout) = match Self::plan(plan).prepare() {
            Ok(prepared) => prepared,
            Err(cause) => {
                drop((config, state, context));
                return finish(report, Err(Diagnostic::build(&Build::Prepare(cause))));
            }
        };
        let mut place = life::domain::Place::default();
        let native = match context.try_build(layout, &mut place) {
            Ok(native) => native,
            Err(cause) => {
                drop((plan, config, state));
                return finish(report, Err(Diagnostic::create(&cause)));
            }
        };
        native.observe(
            (),
            (state, config, wire::Identity, plan, clock),
            |(state, config, wire, plan, clock), _, core| {
                Self::run::<wire::Identity, ID, Date, P, _, _, _, _, Infallible>(
                    &state, config, plan, wire, &clock, core,
                )
            },
            report,
            |report, outcome| provider::finish(report, outcome, finish),
        )
    }

    fn serve_with<W, B, ID, Date, P, C, Report, R>(
        plan: Plan<ID, Date, P>,
        wire: B,
        context: C,
        state: S,
        config: Self::Config,
        report: &mut Report,
        finish: impl FnOnce(&mut Report, Served<'_, C::Shutdown, B::Error>) -> R,
    ) -> R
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
        let owner = match plan.owner::<W>() {
            Ok(owner) => owner,
            Err(cause) => {
                drop((plan, config, state, context, wire));
                let cause = Build::Prepare(BranchError::First(prepare::Error::Resource(cause)));
                return finish(report, Err(Diagnostic::build(&cause)));
            }
        };
        let (plan, clock, layout) = match plan.prepare() {
            Ok(prepared) => prepared,
            Err(cause) => {
                drop((owner, config, state, context, wire));
                return finish(report, Err(Diagnostic::build(&Build::Prepare(cause))));
            }
        };
        let store = storage::Value::new(owner);
        let mut place = life::domain::Place::default();
        let native = match context.try_build(layout, &mut place) {
            Ok(native) => native,
            Err(cause) => {
                drop((store, plan, config, state, wire));
                return finish(report, Err(Diagnostic::create(&cause)));
            }
        };
        native.observe(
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
            |report, outcome| provider::finish(report, outcome, finish),
        )
    }
}
