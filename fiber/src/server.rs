use std::{convert::Infallible, marker::PhantomData};

use dope::core::{BranchError, driver};
use dope::core::driver::life::{creation, domain as generation};
use dope::core::driver::route::Identity;
use dope::core::driver::{settings, storage};
use dope::manifold;
use dope::manifold::app::receive;
use dope::manifold::network::connection::pool::change;
use dope::manifold::network::{listener, wire};
use dope::manifold::network::listener::{handler, Watch};
use dope::manifold::timing;
use dope::manifold::timing::interval;
use dope::manifold::network::connection::pool::recv::input;
use dope::manifold::network::wire::domain;
use dope::runtime::executor;
use dope::runtime::executor::session;
use dope::runtime::executor::session::Completion;
use dope::runtime::shutdown::Requested;
use dope::runtime::topology::lending;
use dope_fiber::task::storage::scope::Brand;
use sark_h1::server::{
    date, deadline::policies,
    listener::{bind, failure},
    run::{self, Plan},
};

/// Preparation failure before a dependent server enters its driver.
#[derive(Debug)]
pub enum PrepareError {
    Date(date::Error),
    Layout(settings::errors::Claim),
}

type Preparation<T> = Result<T, BranchError<run::prepare::Error, settings::errors::Claim>>;
type Install<E> = BranchError<E, manifold::BuildError<bind::Error>>;
pub type Outcome<'a, I, O, T, Q = ()> = Result<
    lending::Result<'a, I, Result<T, listener::ExecutionError>>,
    BranchError<
        generation::Rejected<executor::create::Error<'a>, O>,
        generation::Error<'a, Infallible, lending::Result<'a, I, Result<T, listener::ExecutionError>>, Q>,
    >,
>;

/// Runs a generated HTTP/1 application in its worker's driver.
pub trait Serve<S>: Sized {
    type Config;
    type Input: receive::Resources;

    #[doc(hidden)]
    fn plan<ID: Identity, Date: Identity, P: settings::Profile + timing::Policy>(
        plan: Plan<ID, Date, P>,
    ) -> Plan<ID, Date, P, Self::Input>;

    #[doc(hidden)]
    fn try_app<'brand: 'a, 'a, 'w, 'c, 'd: 'w + 'a + 'c, W, ID, D>(
        brand: Brand<'brand>,
        state: &'a S,
        config: Self::Config,
        binding: driver::Binding<'d>,
        deadline: D,
        clock: &'c date::Clock,
    ) -> Result<
        impl handler::Application<'d, ID, Wire = W, Input = Self::Input>
            + handler::Runtime<'w, 'd, ID>
            + sark_core::duplex::Application<'d>,
        bind::Error,
    >
    where
        W: input::Execution + 'd,
        ID: Identity + 'd,
        D: policies::Policy<'d, ID>,
        S: failure::Policy<W>;

    fn serve<'owner, ID, Date, P, C>(
        plan: Plan<ID, Date, P>,
        context: C,
        state: S,
        config: Self::Config,
        attempt: &'owner mut creation::Attempt,
        teardown: &'owner mut generation::Teardown,
        completion: &'owner mut Completion,
        report: impl FnMut(dope::core::io::Reclaimed),
    ) -> Preparation<Outcome<
        'owner,
        Install<Infallible>,
        ((), Run<'owner, Self, S, wire::Identity, wire::Identity, ID, Date, P>),
        Requested<C::Shutdown>,
        C::Shutdown,
    >>
    where
        ID: Identity,
        Date: Identity,
        P: settings::Profile + timing::Policy,
        C: executor::Build,
        Self::Input: input::Mode<wire::Identity>,
    {
        let (plan, clock, layout) = Self::plan(plan).prepare()?;
        Ok(enter::<Self, _, _, _, _, _, _, _, _>(
            plan, clock, layout, (), wire::Identity, context, state, config,
            attempt, teardown, completion, report,
        ))
    }

    fn serve_with<'owner, W, B, ID, Date, P, C>(
        plan: Plan<ID, Date, P>,
        wire: B,
        context: C,
        state: S,
        config: Self::Config,
        attempt: &'owner mut creation::Attempt,
        teardown: &'owner mut generation::Teardown,
        completion: &'owner mut Completion,
        report: impl FnMut(dope::core::io::Reclaimed),
    ) -> Preparation<Outcome<
        'owner,
        Install<B::Error>,
        (storage::Value<domain::Owner<W, ID>>, Run<'owner, Self, S, W, B, ID, Date, P>),
        Requested<C::Shutdown>,
        C::Shutdown,
    >>
    where
        W: input::Execution,
        W::Bootstrap: domain::Allocate<W> + domain::Bootstrap<W>,
        B: domain::Plan<W, ID>,
        ID: Identity,
        Date: Identity,
        P: settings::Profile + timing::Policy,
        C: executor::Build,
        S: failure::Policy<W>,
        Self::Input: input::Mode<W>,
    {
        let plan = Self::plan(plan);
        let owner = plan.owner::<W>()
            .map_err(|cause| BranchError::First(run::prepare::Error::Resource(cause)))?;
        let (plan, clock, layout) = plan.prepare()?;
        Ok(enter::<Self, _, W, _, _, _, _, _, _>(
            plan, clock, layout, storage::Value::new(owner), wire, context, state, config,
            attempt, teardown, completion, report,
        ))
    }
}

/// The operation retained by a rejected driver entry.
pub struct Run<'r, A: Serve<S>, S, W, B, ID: Identity, Date: Identity, P>
where
    P: settings::Profile + timing::Policy,
{
    finish: &'r mut Completion,
    state: S,
    config: A::Config,
    wire: B,
    plan: Plan<ID, Date, P, A::Input>,
    clock: date::Clock,
    marker: PhantomData<fn() -> (A, W)>,
}


trait Binding<W: input::Execution, ID: Identity, B>: storage::Direct {
    type Error;
    fn bind<'w, 'p: 'w, 'd: 'p>(
        storage: &'w Self::Output<'p, 'd>,
        wire: B,
    ) -> Result<impl change::Prepare<'w, 'd, ID, W>, Self::Error>
    where
        Self: 'd,
        W: 'd,
        ID: 'd;
}

impl<ID: Identity> Binding<wire::Identity, ID, wire::Identity> for () {
    type Error = Infallible;
    fn bind<'w, 'p: 'w, 'd: 'p>(
        _: &'w (),
        wire: wire::Identity,
    ) -> Result<impl change::Prepare<'w, 'd, ID, wire::Identity>, Self::Error>
    where
        Self: 'd,
        ID: 'd,
    {
        Ok(domain::Local::new(wire))
    }
}

impl<W, ID, B> Binding<W, ID, B> for storage::Value<domain::Owner<W, ID>>
where
    W: input::Execution,
    W::Bootstrap: domain::Bootstrap<W>,
    ID: Identity,
    B: domain::Plan<W, ID>,
{
    type Error = B::Error;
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


fn enter<'owner, A, S, W, B, V, ID, Date, P, C>(
    plan: Plan<ID, Date, P, A::Input>,
    clock: date::Clock,
    layout: settings::Config,
    storage: V,
    wire: B,
    context: C,
    state: S,
    config: A::Config,
    attempt: &'owner mut creation::Attempt,
    teardown: &'owner mut generation::Teardown,
    completion: &'owner mut Completion,
    report: impl FnMut(dope::core::io::Reclaimed),
) -> Outcome<
    'owner, Install<V::Error>, (V, Run<'owner, A, S, W, B, ID, Date, P>),
    Requested<C::Shutdown>, C::Shutdown,
>
where
    A: Serve<S>,
    S: failure::Policy<W>,
    W: input::Execution,
    A::Input: input::Mode<W>,
    V: Binding<W, ID, B>,
    ID: Identity,
    Date: Identity,
    P: settings::Profile + timing::Policy,
    C: executor::Build,
{
    let op = Run { finish: completion, state, config, wire, plan, clock, marker: PhantomData };
    let generation = match context.try_build(attempt, layout) {
        Ok(generation) => generation,
        Err(cause) => return Err(BranchError::First(generation::Rejected {
            cause, operation: (storage, op),
        })),
    };
    executor::enter(generation, teardown, storage, op, report).map_err(BranchError::Second)
}

impl<'r, A, S, W, B, V, ID, Date, P, Q, E> executor::Op<V, Q>
    for Run<'r, A, S, W, B, ID, Date, P>
where
    A: Serve<S>,
    S: failure::Policy<W>,
    W: input::Execution,
    A::Input: input::Mode<W>,
    V: Binding<W, ID, B, Error = E>,
    ID: Identity,
    Date: Identity,
    P: settings::Profile + timing::Policy,
    Q: executor::Startup,
{
    type Output = lending::Result<'r, Install<E>, Result<Requested<Q>, listener::ExecutionError>>;

    fn run<'scope, 'life, 'p, 'd>(
        self,
        storage: storage::Loan<'life, 'p, 'd, V>,
        mut session: session::Session<'scope, 'life, 'd, Q>,
    ) -> Self::Output
    where
        'd: 'p,
        'p: 'life,
        'life: 'scope,
        Self: 'd,
        V: 'd,
        Q: 'd,
    {
        let Self { finish, state, config, wire, plan, clock, marker: _ } = self;
        let wire = V::bind(storage.pinned().get_ref(), wire)
            .map_err(|cause| lending::Error::Build(BranchError::First(cause)))?;
        let (install, deadline) = plan.into_install(wire);
        let mut watch = Watch::new();
        let hash = dope::runtime::random::HashState::new(&session.driver(), listener::Domain::for_listener(ID::ID.raw()));
        let completed = Brand::with(|brand| {
            let prepared = install.prepare(hash, &mut session.driver())
                .map_err(|cause| lending::Error::Build(
                    BranchError::Second(manifold::BuildError::Create(cause)),
                ))?;
            let mut driver = session.driver();
            let app = A::try_app::<W, ID, _>(
                brand, &state, config, prepared.binding(driver.driver_ref()), deadline, &clock,
            )
            .map_err(|cause| lending::Error::Build(
                BranchError::Second(manifold::BuildError::Factory(cause)),
            ))?;
            let (watch, wait) = watch.split();
            let listener = prepared.build(app, watch, &mut driver)
                .map_err(|cause| lending::Error::Build(
                    BranchError::Second(manifold::BuildError::Create(cause)),
                ))?;
            let date = interval::Interval::<Date>::every_second(&mut driver)
                .map_err(|cause| lending::Error::Build(
                    BranchError::Second(manifold::BuildError::Create(cause)),
                ))?;
            let native = run::Root::new(listener, &clock, date);
            let session = match session.admit(None) {
                Ok(session) => session,
                Err(failed) => return Ok(failed.complete()),
            };
            Ok(session.drive_until(native, wait))
        })?;
        watch.finish(completed.finish(finish))
    }
}
