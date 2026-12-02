use std::{convert::Infallible, marker, mem};

use dope::core::driver;
use dope::core::driver::route::{Identity, KeyTag};
use dope::manifold;
use dope::manifold::app::{creation, env, receive};
use dope::manifold::network::connection::egress::exec;
use dope::manifold::network::connection::pool::change;
use dope::manifold::network::listener;
use dope::manifold::network::listener::handler;
use dope::manifold::network::listener::handler::failures;
use dope::manifold::network::wire::Spec;
use dope::manifold::timing;
use dope::net::link::egress::data;
use dope::net::tcp;
use dope::runtime::random::HashState;
use sark_core::life::{mode, session};

use crate::{
    conn::config,
    server::{
        self, app,
        runtime::{Plan, app::App, startup::Failure},
    },
};

type Bound<'watch, 'w, 'd, ID, R, W, M, D, P, A = (), G = R> = listener::Listener<
    'watch,
    'w,
    'd,
    ID,
    App<'d, ID, A, W, P, o3::buffer::segments::raw::Data<'d, (), Infallible>, (R, M, D), G>,
    env::Bundle<tcp::Tcp, W, timing::Throughput>,
>;

pub struct Prepared<
    'w,
    'd: 'w,
    ID: Identity,
    W: Spec,
    B,
    E,
    K: Copy + 'd,
    X: exec::Mode,
    M,
    P,
    C = server::Plan,
> where
    E: data::raw::Payload<'d> + 'd,
{
    protocol: C,
    fault: P,
    mode: M,
    task_cap: usize,
    listener:
        listener::Prepared<'w, 'd, ID, env::Bundle<tcp::Tcp, W, timing::Throughput>, B, E, K, X>,
}

impl<'w, 'd: 'w, ID: Identity + 'd, W, B, E, K: Copy + 'd, X: exec::Mode, M, P, C>
    Prepared<'w, 'd, ID, W, B, E, K, X, M, P, C>
where
    W: Spec + 'd,
    B: change::Prepare<'w, 'd, ID, W>,
    E: data::raw::Payload<'d> + 'd,
{
    pub fn binding(&self, driver: driver::Reference<'d>) -> driver::Binding<'d> {
        self.listener.binding(driver)
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, W, B, E, K: Copy + 'd, X: exec::Mode, M, P>
    Prepared<'w, 'd, ID, W, B, E, K, X, M, P>
where
    W: Spec + 'd,
    B: change::Prepare<'w, 'd, ID, W>,
    E: data::raw::Payload<'d> + 'd,
{
    pub fn try_configure<G, A: app::Spec<'d, G>, D>(
        self,
        deadlines: D,
        service: A,
    ) -> Result<
        Prepared<
            'w,
            'd,
            ID,
            W,
            B,
            E,
            K,
            X,
            M,
            P,
            (
                server::Config,
                usize,
                config::Config,
                o3::buffer::hold::limits::Bound,
                A,
                D,
                marker::PhantomData<fn() -> G>,
            ),
        >,
        config::Error,
    > {
        let limits = self.protocol.config();
        let resident = self.protocol.resident_len();
        let machine = self.protocol.build()?;
        let retention = crate::INGRESS_RETENTION
            .try_limit(service.layout().bytes())
            .map_err(config::Error::IngressBudgetOverflow)?;
        Ok(Prepared {
            protocol: (
                limits,
                resident,
                machine,
                retention,
                service,
                deadlines,
                marker::PhantomData,
            ),
            fault: self.fault,
            mode: self.mode,
            task_cap: self.task_cap,
            listener: self.listener,
        })
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, W, B, E, K: Copy + 'd, X: exec::Mode, M, P, A, D, G>
    Prepared<
        'w,
        'd,
        ID,
        W,
        B,
        E,
        K,
        X,
        M,
        P,
        (
            server::Config,
            usize,
            config::Config,
            o3::buffer::hold::limits::Bound,
            A,
            D,
            marker::PhantomData<fn() -> G>,
        ),
    >
where
    W: Spec + 'd,
    B: change::Prepare<'w, 'd, ID, W>,
    E: data::raw::Payload<'d> + 'd,
    A: app::Spec<'d, G>,
{
    pub fn build<'watch, R>(
        self,
        router: R,
        watch: &'watch listener::Watch<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        Bound<'watch, 'w, 'd, ID, R, W, M, D, P, A, G>,
        manifold::BuildError<Failure<Infallible>>,
    >
    where
        R: crate::server::task::TaskCases<'d, ID>,
        A: app::Select<'d, R, G>,
        D: crate::server::task::timers::Policy<'d>,
        App<'d, ID, A, W, P, o3::buffer::segments::raw::Data<'d, (), Infallible>, (R, M, D), G>:
            handler::Application<
                    'w,
                    'd,
                    ID,
                    Wire = W,
                    Input = receive::Scoped<true>,
                    Egress = E,
                    EgressTag = K,
                    EgressMode = X,
                >,
    {
        let (limits, resident, machine, retention, service, deadlines, _) = self.protocol;
        let app = App::<
            'd,
            ID,
            A,
            W,
            P,
            o3::buffer::segments::raw::Data<'d, (), Infallible>,
            (R, M, D),
            G,
        >::try_task(
            router,
            limits,
            resident,
            machine,
            self.task_cap,
            self.mode,
            deadlines,
            self.fault,
            service,
            retention,
        )
        .map_err(manifold::BuildError::Factory)?;
        self.listener
            .build(app, watch, driver)
            .map_err(manifold::BuildError::Create)
    }
}

#[must_use]
pub struct Tasks<ID: Identity, M = mode::Disabled, P = failures::Close> {
    plan: Plan<ID>,
    task_cap: usize,
    mode: M,
    fault: P,
}

impl<ID: Identity> Tasks<ID> {
    pub(in crate::server) const fn new(plan: Plan<ID>, task_cap: usize) -> Self {
        Self {
            plan,
            task_cap,
            mode: mode::Disabled,
            fault: failures::Close,
        }
    }
}

impl<ID: Identity, P> Tasks<ID, mode::Disabled, P> {
    pub fn observe<O>(self, observer: O) -> Tasks<ID, mode::Observed<O>, P> {
        Tasks {
            plan: self.plan,
            task_cap: self.task_cap,
            mode: mode::Observed::new(observer),
            fault: self.fault,
        }
    }
}

impl<ID: Identity, M> Tasks<ID, M> {
    pub fn report<C>(self, report: C) -> Tasks<ID, M, C> {
        Tasks {
            plan: self.plan,
            task_cap: self.task_cap,
            mode: self.mode,
            fault: report,
        }
    }
}

impl<ID: Identity, M, P> Tasks<ID, M, P> {
    pub fn with_age(mut self, config: session::Config) -> Self {
        self.plan = self
            .plan
            .with_life(handler::Lifetime::graceful(config.age(), config.drain()));
        self
    }

    pub fn prepare_in<'w, 'd: 'w, W, B, E, K: Copy + 'd, X: exec::Mode>(
        self,
        wire: B,
        hash: HashState<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Prepared<'w, 'd, ID, W, B, E, K, X, M, P>, creation::Error>
    where
        ID: 'd,
        W: Spec + 'd,
        B: change::Prepare<'w, 'd, ID, W>,
        E: data::raw::Payload<'d> + 'd,
    {
        let (install, protocol) = self.plan.into_install(wire);
        let listener = install.prepare(hash, driver)?;
        Ok(Prepared {
            protocol,
            fault: self.fault,
            mode: self.mode,
            task_cap: self.task_cap,
            listener,
        })
    }
}

const _: () = {
    assert!(mem::size_of::<Tasks<KeyTag<0>>>() == mem::size_of::<(Plan<KeyTag<0>>, usize)>());
    assert!(mem::align_of::<Tasks<KeyTag<0>>>() == mem::align_of::<(Plan<KeyTag<0>>, usize)>());
    assert!(
        mem::size_of::<Tasks<KeyTag<0>, mode::Observed<()>>>()
            == mem::size_of::<(Plan<KeyTag<0>>, usize)>()
    );
};
