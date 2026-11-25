//! Static host for protocol-independent server applications.
use crate::server::app::{self, Spec};
use dope::core::{driver::route::Identity, random};
use sark_http::payload::compress::dynamic::hash;

mod state;
pub use state::State;
mod report;
use std::{marker, pin};

use dope::core::driver;
use dope::core::driver::schedule::clock;
use dope::manifold::app::receive;
use dope::manifold::app::receive::limits::Budget;
use dope::manifold::network::listener::{conn, handler};
use dope::manifold::network::connection::egress::exec;
use dope::manifold::network::connection::pool::recv::input::Execution;
use dope::manifold::network::connection::slot::types::CloseGate;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::scoped;
use handler::{failures, retire, send};
use o3::buffer::resident;
pub use report::Fault;
pub(in crate::server) use report::response;
use sark_core::{
    life::mode,
    manifold::{schedule, server::drain},
};

use crate::{
    conn::{config, ingress::PrefacePhase, preface},
    server::{
        self,
        runtime::{
            self, Context,
            input::{self, Read, Turn},
            modes::Deadline,
            output::{
                self,
                flush::{self, End, Payload},
            },
        },
    },
};

pub trait Http<'d, ID: Identity> {
    type Router;
    type Tasks;
    type Limits;
    type Execution;
    type Mode;
    type Deadlines;
    type State;
    type Evidence: crate::conn::event::Evidence;
}

impl<'d, ID: Identity> Http<'d, ID> for () {
    type Router = ();
    type Tasks = ();
    type Limits = ();
    type Execution = ();
    type Mode = mode::Disabled;
    type Deadlines = ();
    type State = ();
    type Evidence = crate::conn::event::Ignore;
}

#[pin_project::pin_project]
pub struct App<
    'd,
    ID: Identity,
    A: Spec<'d>,
    W: wire::Spec = wire::Identity,
    F = failures::Close,
    B = resident::Shared<'d>,
    H: Http<'d, ID> = (),
> {
    #[pin]
    pub(in crate::server) router: H::Router,
    pub(in crate::server) tasks: <H as Http<'d, ID>>::Tasks,
    pub(in crate::server) limits: H::Limits,
    pub(in crate::server) machine: config::Validated<crate::ServerRole>,
    pub(in crate::server) execution: H::Execution,
    pub(in crate::server) mode: H::Mode,
    pub(in crate::server) deadlines: H::Deadlines,
    pub(in crate::server) app: A,
    pub(in crate::server) fault: F,
    pub(in crate::server) retention: Budget,
    pub(in crate::server) wire: marker::PhantomData<fn() -> (W, B, &'d ())>,
}

impl<'d, ID: Identity, A: Spec<'d>, W: wire::Spec + 'd, F, B> App<'d, ID, A, W, F, B> {
    pub fn new(app: A, plan: server::Plan, fault: F) -> Result<Self, config::Error> {
        let layout = app.layout();
        let minimum = plan.resident_len();
        let machine = plan.build_for(layout.streams())?;
        let machine = config::Validated::new(machine)?;
        Self::from_machine(app, layout, machine, minimum, fault)
    }

    pub(super) fn from_machine(
        app: A,
        layout: app::Layout,
        machine: config::Validated<crate::ServerRole>,
        minimum: usize,
        fault: F,
    ) -> Result<Self, config::Error> {
        let bytes = layout.bytes();
        let per = crate::INGRESS_RETENTION
            .try_limit(bytes)
            .map_err(config::Error::IngressBudgetOverflow)?;
        Ok(Self {
            router: (),
            tasks: (),
            limits: (),
            machine,
            execution: (),
            mode: mode::Disabled,
            deadlines: (),
            app,
            fault,
            retention: Budget::new(per, minimum),
            wire: marker::PhantomData,
        })
    }

    pub fn connection_after_preface(
        &self,
        seed: &random::Seed,
        _: preface::Complete,
    ) -> Result<State<'d, ID, A>, runtime::Build<A::Build>>
    where
        A: app::Application<'d, crate::conn::event::Ignore, conn::Id<'d, ID>>,
    {
        State::try_new(
            &self.app,
            &self.machine,
            hash::Seed::new(seed),
            PrefacePhase::InitialSettings,
        )
    }

    #[inline(always)]
    pub(super) fn resume<'w>(
        &mut self,
        state: &mut State<'d, ID, A>,
        conn: &mut Context<'_, 'w, 'd, ID, A, W, B>,
        driver: &mut driver::Context<'_, 'd>,
        egress: schedule::Egress,
        source: Option<&mut Turn<'_, 'w, 'd, W>>,
    ) -> Result<drain::Progress, app::Error<A::Failure>>
    where
        'd: 'w,
        A: app::Application<'d, crate::conn::event::Ignore, conn::Id<'d, ID>>,
        B: Payload<'d>,
        F: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    {
        let owner = conn.id();
        let work = conn.work();
        let wake = conn.wake_target();
        let mut http = ();
        let mut read = Read {
            app: &mut self.app,
            state: &mut state.app,
            connection: &mut state.carrier,
            http: &mut http,
            turn: app::Turn::new(owner, work, wake, driver),
            egress,
            report: &mut self.fault,
        };
        match source {
            Some(source) => read.read(source),
            None => read.resume::<W>(),
        }
    }

    pub(super) fn fail(
        &mut self,
        state: &mut State<'d, ID, A>,
        conn: &mut Context<'_, '_, 'd, ID, A, W, B>,
        driver: &mut driver::Context<'_, 'd>,
        error: app::Error<A::Failure>,
    ) where
        A: app::Application<'d, crate::conn::event::Ignore, conn::Id<'d, ID>>,
        B: Payload<'d>,
        F: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    {
        let code = <F as Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>>::failed(
            &mut self.fault,
            conn.id(),
            error,
        );
        if let Err((cause, _)) = flush::finish(state, conn, driver, Some(code), &mut mode::Disabled) {
            <F as Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>>::output(
                &mut self.fault,
                conn.id(),
                cause,
            );
        }
    }

    #[inline(always)]
    pub(super) fn activate<'w, T>(
        &mut self,
        state: &mut State<'d, ID, A>,
        conn: &mut Context<'_, 'w, 'd, ID, A, W, B>,
        driver: &mut driver::Context<'_, 'd>,
        egress: schedule::Egress,
        mut source: Option<&mut Turn<'_, 'w, 'd, W>>,
    ) where
        'd: 'w,
        A: app::Application<'d, crate::conn::event::Ignore, conn::Id<'d, ID>>,
        B: Payload<'d>,
        F: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
        T: Deadline<'d, ID, A, W, F, B>,
    {
        let wake = conn.wake_target();
        let result = self.resume(state, conn, driver, egress, source.as_deref_mut());
        if source.as_deref().is_some_and(Turn::is_failed) {
            return;
        }
        if let Some(error) = drain::Progress::error(result, wake)
            && !input::pending(state, conn, &error)
        {
            if let Some(source) = source {
                source.discard();
            }
            self.fail(state, conn, driver, error);
            return;
        }
        T::flush(self, state, conn, driver);
    }
}

impl<'d, ID: Identity, A, W, F, B> handler::Application<'d, ID> for App<'d, ID, A, W, F, B>
where
    A: app::Application<'d, crate::conn::event::Ignore, conn::Id<'d, ID>>,
    F: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    A::Timing: Deadline<'d, ID, A, W, F, B>,
    B: Payload<'d> + 'd,
    W: Execution + 'd,
    receive::Scoped<true>: receive::Mode<W>,
{
    type Conn = State<'d, ID, A>;
    type Build = runtime::Build<A::Build>;
    type Wire = W;
    type WireFailure = Self;
    type Retirement = retire::Close;
    type Egress = B;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<A::Egress>;
    type Input = receive::Scoped<true>;
    type Send = send::Run;

    fn is_gated(conn: &Self::Conn) -> bool {
        conn.carrier.status().input_blocked()
    }

    fn is_blocked(
        self: pin::Pin<&Self>,
        state: &Self::Conn,
        _: conn::Ref<'_, '_, 'd, ID, W>,
    ) -> bool {
        !state.carrier.output().is_empty()
    }

    fn timing(&self) -> handler::Timing {
        <A::Timing as Deadline<'d, ID, A, W, F, B>>::TIMING
    }

    fn timeout<'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: conn::Ctx<'e, '_, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> handler::Timeout<'d> {
        <A::Timing as Deadline<'d, ID, A, W, F, B>>::timeout(self.get_mut(), state, &mut conn, driver)
    }

    fn drain<'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: conn::Ctx<'e, '_, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> handler::Drain {
        state.begin_drain();
        if let Err((cause, _)) = flush::finish(state, &mut conn, driver, None, &mut mode::Disabled) {
            <F as Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>>::output(
                &mut self.get_mut().fault,
                conn.id(),
                cause,
            );
        }
        match output::State::settle(state) {
            End::Close => handler::Drain::Complete,
            End::Keep => handler::Drain::Pending,
        }
    }

    fn deadline(self: pin::Pin<&Self>, _: clock::Clock<'_, 'd>) -> Option<clock::Deadline<'d>> {
        None
    }

    fn connection(self: pin::Pin<&Self>, seed: &random::Seed) -> Result<Self::Conn, Self::Build> {
        let this = self.get_ref();
        State::try_new(
            &this.app,
            &this.machine,
            hash::Seed::new(seed),
            PrefacePhase::Magic,
        )
    }

    fn build_failed(self: pin::Pin<&mut Self>, cause: Self::Build) {
        <F as Fault<'d, W, A::Failure, ID, Self::Build>>::construction(
            &mut self.get_mut().fault,
            cause,
        );
    }

    fn close_gate(
        self: pin::Pin<&Self>,
        state: &Self::Conn,
        conn: conn::Ref<'_, '_, 'd, ID, W>,
    ) -> CloseGate {
        if state.carrier.output().is_empty() || conn.is_terminal() {
            CloseGate::Immediate
        } else {
            CloseGate::Deferred
        }
    }

    fn activate<'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: conn::Ctx<'e, '_, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        self.get_mut().activate::<A::Timing>(
            state,
            &mut conn,
            driver,
            schedule::Egress::Unchanged,
            None,
        );
    }

    fn close(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        owner: conn::Id<'d, ID>,
    ) {
        let this = self.get_mut();
        this.app.close(&mut state.app, &mut state.carrier, owner);
    }
}

impl<'d, ID: Identity, A, W, F, B> send::Drive<'d, ID> for App<'d, ID, A, W, F, B>
where
    A: app::Application<'d, crate::conn::event::Ignore, conn::Id<'d, ID>>,
    F: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    A::Timing: Deadline<'d, ID, A, W, F, B>,
    B: Payload<'d> + 'd,
    W: Execution + 'd,
    receive::Scoped<true>: receive::Mode<W>,
{
    fn send<'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: conn::Ctx<'e, '_, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        self.get_mut().activate::<A::Timing>(
            state,
            &mut conn,
            driver,
            schedule::Egress::Released,
            None,
        );
    }
}

impl<'w, 'd: 'w, ID: Identity, A, W, F, B> handler::Scoped<'w, 'd, ID> for App<'d, ID, A, W, F, B>
where
    A: app::Application<'d, crate::conn::event::Ignore, conn::Id<'d, ID>>,
    F: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    A::Timing: Deadline<'d, ID, A, W, F, B>,
    B: Payload<'d> + 'd,
    W: Execution + 'd,
    receive::Scoped<true>: receive::Mode<W>,
{
    fn retention(&self) -> Budget {
        self.retention
    }

    fn scoped_chunk<'s, 'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: conn::Ctx<'e, 'w, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        chunk: scoped::Input<'s, 'w, 'd, W>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>> {
        let mut source = Turn::new(chunk);
        self.get_mut().activate::<A::Timing>(
            state,
            &mut conn,
            driver,
            schedule::Egress::Unchanged,
            Some(&mut source),
        );
        source.settle()
    }
}

impl<'d, ID: Identity, T: crate::server::sync::Dispatch<'d>, W: wire::Spec + 'd, F, B>
    App<'d, ID, crate::server::sync::Route<T>, W, F, B>
{
    pub fn try_sync(route: T, plan: server::Plan, fault: F) -> Result<Self, config::Error> {
        let machine = config::Validated::new(plan.build()?)?;
        let minimum = plan.resident_len();
        let route = crate::server::sync::Route::new(route, plan.config());
        let layout = app::Spec::layout(&route);
        Self::from_machine(route, layout, machine, minimum, fault)
    }
}
