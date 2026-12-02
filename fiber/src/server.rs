use std::convert::Infallible;

use dope::core::client::provider::{self, Setup};
use dope::core::driver::route::Identity;
use dope::core::driver::{settings, storage};
use dope::core::executor::{self, Requested};
use dope::core::topology::lending;
use dope::core::{BranchError, driver};
use dope::manifold;
use dope::manifold::app::receive;
use dope::manifold::network::connection::pool::change;
use dope::manifold::network::listener::{self, Watch};
use dope::manifold::network::wire::{self, domain};
use dope::manifold::timing;
use sark_h1::server::{
    date,
    deadline::policies,
    listener::{bind, failure},
    run::{self, Plan},
};

type Preparation = BranchError<run::prepare::Error, settings::errors::Claim>;

#[derive(Debug)]
pub enum Build<P> {
    Prepare(Preparation),
    Wire(P),
    Listener(manifold::BuildError<bind::Error>),
}

pub type Error<O, I, Q = ()> =
    provider::Error<O, Build<I>, Requested<Q>, listener::ExecutionError, Q>;

pub trait Serve<S>: Sized {
    type Config;
    type Input: receive::Resources;

    fn plan<ID: Identity, Date: Identity, P: settings::Profile + timing::Policy>(
        plan: Plan<ID, Date, P>,
    ) -> Plan<ID, Date, P, Self::Input>;

    fn run<'a, 'w, 'c, 'env: 'd, 'd: 'w + 'a + 'c, W, ID, Date, Profile, Prepare, D, Q, Report>(
        state: &'a S,
        config: Self::Config,
        install: listener::Install<
            'w,
            ID,
            manifold::app::env::Bundle<dope::net::tcp::Tcp, W, Profile>,
            Prepare,
        >,
        hash: dope::runtime::random::HashState<'d>,
        deadline: D,
        clock: &'c date::Clock,
        watch: &mut Watch<'d>,
        core: &mut driver::life::Core<'env, 'd, Q, Report>,
    ) -> Result<
        executor::session::Result<
            Result<
                std::ops::ControlFlow<listener::AcceptError, Requested<Q>>,
                executor::drive::Error,
            >,
            Q::Error,
        >,
        manifold::BuildError<bind::Error>,
    >
    where
        W: wire::Spec + 'd,
        ID: Identity + 'd,
        Date: Identity,
        Profile: settings::Profile + timing::Policy,
        Prepare: change::Prepare<'w, 'd, ID, W>,
        D: policies::Policy<'d, ID>,
        Q: executor::Startup,
        Report: dope::core::io::Report,
        S: failure::Policy<W>;

    fn serve<ID, Date, P, C>(
        plan: Plan<ID, Date, P>,
        context: C,
        state: S,
        config: Self::Config,
    ) -> Result<
        Requested<C::Shutdown>,
        Error<
            (
                (),
                S,
                Self::Config,
                wire::Identity,
                Plan<ID, Date, P, Self::Input>,
                date::Clock,
            ),
            Infallible,
            C::Shutdown,
        >,
    >
    where
        ID: Identity,
        Date: Identity,
        P: settings::Profile + timing::Policy,
        C: executor::Build,
    {
        Self::serve_observed(plan, context, state, config, ()).0
    }

    fn serve_observed<ID, Date, P, C, Report>(
        plan: Plan<ID, Date, P>,
        context: C,
        state: S,
        config: Self::Config,
        mut report: Report,
    ) -> (
        Result<
            Requested<C::Shutdown>,
            Error<
                (
                    (),
                    S,
                    Self::Config,
                    wire::Identity,
                    Plan<ID, Date, P, Self::Input>,
                    date::Clock,
                ),
                Infallible,
                C::Shutdown,
            >,
        >,
        Report,
    )
    where
        ID: Identity,
        Date: Identity,
        P: settings::Profile + timing::Policy,
        C: executor::Build,
        Report: dope::core::io::Report,
    {
        let prepared = Self::plan(plan).prepare();
        let result = match prepared {
            Ok((plan, clock, layout)) => enter::<Self, S, wire::Identity, _, _, _, _, _, _>(
                plan,
                clock,
                layout,
                (),
                wire::Identity,
                context,
                state,
                config,
                &mut report,
            ),
            Err(cause) => Err(Error::build(Build::Prepare(cause))),
        };
        (result, report)
    }

    fn serve_with<W, B, ID, Date, P, C>(
        plan: Plan<ID, Date, P>,
        wire: B,
        context: C,
        state: S,
        config: Self::Config,
    ) -> Result<
        Requested<C::Shutdown>,
        Error<
            (
                storage::Value<domain::Owner<W, ID>>,
                S,
                Self::Config,
                B,
                Plan<ID, Date, P, Self::Input>,
                date::Clock,
            ),
            B::Error,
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
        S: failure::Policy<W>,
    {
        Self::serve_with_observed(plan, wire, context, state, config, ()).0
    }

    fn serve_with_observed<W, B, ID, Date, P, C, Report>(
        plan: Plan<ID, Date, P>,
        wire: B,
        context: C,
        state: S,
        config: Self::Config,
        mut report: Report,
    ) -> (
        Result<
            Requested<C::Shutdown>,
            Error<
                (
                    storage::Value<domain::Owner<W, ID>>,
                    S,
                    Self::Config,
                    B,
                    Plan<ID, Date, P, Self::Input>,
                    date::Clock,
                ),
                B::Error,
                C::Shutdown,
            >,
        >,
        Report,
    )
    where
        W: wire::Spec,
        W::Bootstrap: domain::Allocate<W> + domain::Bootstrap<W>,
        B: domain::Plan<W, ID>,
        ID: Identity,
        Date: Identity,
        P: settings::Profile + timing::Policy,
        C: executor::Build,
        Report: dope::core::io::Report,
        S: failure::Policy<W>,
    {
        let plan = Self::plan(plan);
        let result = match plan.owner::<W>() {
            Err(cause) => Err(Error::build(Build::Prepare(BranchError::First(
                run::prepare::Error::Resource(cause),
            )))),
            Ok(owner) => match plan.prepare() {
                Err(cause) => Err(Error::build(Build::Prepare(cause))),
                Ok((plan, clock, layout)) => enter::<Self, S, W, _, _, _, _, _, _>(
                    plan,
                    clock,
                    layout,
                    storage::Value::new(owner),
                    wire,
                    context,
                    state,
                    config,
                    &mut report,
                ),
            },
        };
        (result, report)
    }
}

trait Binding<W: wire::Spec, ID: Identity, B>: storage::Build<Error = Infallible> {
    type Failure;
    fn bind<'w, 'p: 'w, 'd: 'p>(
        storage: &'w Self::Output<'p, 'd>,
        wire: B,
    ) -> Result<impl change::Prepare<'w, 'd, ID, W>, Self::Failure>
    where
        Self: 'd,
        W: 'd,
        ID: 'd;
}

impl<ID: Identity> Binding<wire::Identity, ID, wire::Identity> for () {
    type Failure = Infallible;
    fn bind<'w, 'p: 'w, 'd: 'p>(
        _: &'w (),
        wire: wire::Identity,
    ) -> Result<impl change::Prepare<'w, 'd, ID, wire::Identity>, Infallible>
    where
        Self: 'd,
        ID: 'd,
    {
        Ok(wire)
    }
}

impl<W, ID, B> Binding<W, ID, B> for storage::Value<domain::Owner<W, ID>>
where
    W: wire::Spec,
    W::Bootstrap: domain::Bootstrap<W>,
    ID: Identity,
    B: domain::Plan<W, ID>,
{
    type Failure = B::Error;
    fn bind<'w, 'p: 'w, 'd: 'p>(
        owner: &'w domain::Owner<W, ID>,
        wire: B,
    ) -> Result<impl change::Prepare<'w, 'd, ID, W>, B::Error>
    where
        Self: 'd,
        W: 'd,
        ID: 'd,
    {
        owner.bind(wire)
    }
}

fn enter<A, S, W, B, V, ID, Date, P, C>(
    plan: Plan<ID, Date, P, A::Input>,
    clock: date::Clock,
    layout: settings::Config,
    storage: V,
    wire: B,
    context: C,
    state: S,
    config: A::Config,
    report: &mut impl dope::core::io::Report,
) -> Result<
    Requested<C::Shutdown>,
    Error<(V, S, A::Config, B, Plan<ID, Date, P, A::Input>, date::Clock), V::Failure, C::Shutdown>,
>
where
    A: Serve<S>,
    S: failure::Policy<W>,
    W: wire::Spec,
    V: Binding<W, ID, B>,
    ID: Identity,
    Date: Identity,
    P: settings::Profile + timing::Policy,
    C: executor::Build,
{
    let generation = match context.try_build(layout) {
        Ok(generation) => generation,
        Err(cause) => {
            return Err(Error::Create {
                operation: (storage, state, config, wire, plan, clock),
                cause,
            });
        }
    };
    Error::completed(generation.run(
        storage,
        (state, config, wire, plan, clock),
        |(state, config, wire, plan, clock), storage, core| {
            let wire = V::bind(storage.pinned().get_ref(), wire)
                .map_err(|cause| lending::Error::Build(Build::Wire(cause)))?;
            let (install, deadline) = plan.into_install(wire);
            let mut watch = Watch::new();
            let hash = dope::runtime::random::HashState::new(
                &core.driver(),
                listener::Domain::for_listener(ID::ID.raw()),
            );
            let result = A::run::<W, ID, Date, P, _, _, _, _>(
                &state, config, install, hash, deadline, &clock, &mut watch, core,
            )
            .map_err(|cause| lending::Error::Build(Build::Listener(cause)))?;
            watch.finish(result).map_err(lending::Error::Run)
        },
        report,
    ))
}

pub fn provider<'env, P, ID, Date, Profile, I, C, Config, F, Report>(
    plan: Plan<ID, Date, Profile, I>,
    context: C,
    provider: P,
    config: Config,
    body: F,
    report: &'env mut Report,
) -> Result<
    Requested<C::Shutdown>,
    Error<
        (P, Plan<ID, Date, Profile, I>, date::Clock, Config),
        provider::SetupError<P>,
        C::Shutdown,
    >,
>
where
    P: Setup,
    ID: Identity,
    Date: Identity,
    Profile: settings::Profile + timing::Policy,
    I: receive::Resources,
    C: executor::Build,
    C::Shutdown: 'env,
    (P, Plan<ID, Date, Profile, I>, date::Clock, Config): 'env,
    Report: dope::core::io::Report,
    F: 'env
        + for<'life, 'p, 'd> FnOnce(
            (P, Plan<ID, Date, Profile, I>, date::Clock, Config),
            storage::Loan<'life, 'p, 'd, ()>,
            &mut driver::life::Core<'env, 'd, C::Shutdown, Report>,
        ) -> lending::Result<
            Build<provider::SetupError<P>>,
            Result<Requested<C::Shutdown>, listener::ExecutionError>,
            <C::Shutdown as executor::Startup>::Error,
        >,
{
    let clock = match date::Clock::new() {
        Ok(clock) => clock,
        Err(cause) => {
            return Err(Error::build(Build::Prepare(BranchError::First(
                run::prepare::Error::Date(cause),
            ))));
        }
    };
    let layout = match settings::claim::Needs::from_tree(&(&provider, &plan))
        .and_then(|needs| needs.apply_to(plan.config()))
    {
        Ok(layout) => layout,
        Err(cause) => return Err(Error::build(Build::Prepare(BranchError::Second(cause)))),
    };
    let generation = match context.try_build(layout) {
        Ok(generation) => generation,
        Err(cause) => {
            return Err(Error::Create {
                operation: (provider, plan, clock, config),
                cause,
            });
        }
    };
    Error::completed(generation.run((), (provider, plan, clock, config), body, report))
}
