//! Static host for protocol-independent server applications.
use core::{convert::Infallible, ops::ControlFlow};
use std::{
    marker,
    mem::{replace, take},
    pin,
};

use dope::core::driver::schedule::{clock, ready::task::owner};
use dope::core::{driver, driver::route::Identity, random};
use dope::manifold::app::receive;
use dope::manifold::app::receive::limits::Budget;
use dope::manifold::network::connection::egress::{self, exec};
use dope::manifold::network::connection::slot::types::CloseGate;
use dope::manifold::network::listener::{
    conn::{self, Ctx, Id, Ref, deadline},
    handler,
};
use dope::manifold::network::wire::receive::scoped;
use dope::manifold::network::wire::{self, open, terminal};
use dope::net::link::egress::data;
use handler::{Application, failures};
use o3::{
    alloc,
    buffer::{bytes, resident, segments, storage::Shared},
    depot::{array::Index, capacity, map::direct},
    mem::{self, quota, slot},
};
use sark_core::{
    body::credit,
    duplex,
    life::{self, audit, exchange, mode, owners},
    manifold::{
        schedule,
        server::{Connection, Event, drain, timing},
        stream::{Boundary, Message},
    },
};
use sark_http::{
    field::metadata::section::{self, rules},
    preface::Prefix,
    owner::{Effect, cause},
    payload::compress::dynamic::hash,
};

use crate::{
    ServerRole,
    conn::{
        Error, config, event, ingress::PrefacePhase, machine, machine::ops, outputs::transfer,
        preface,
    },
    frame::numbers,
    server::{
        self,
        app::{self, Fault, Spec},
        runtime::{
            self, Context,
            input::{self, Drain, Read, Turn},
            modes,
            output::{self, End},
            startup::Failure,
        },
        state::{Projection, try_sync},
        task::{
            self, Transport,
            app::turn::{self, Schedule},
            registry,
            response::{deadline::Deadline, expiry},
            timers,
        },
    },
};

mod state;
pub use state::State;

pub trait Http<'d, ID: Identity> {
    type Router;
    type Tasks;
    type Limits;
    type Execution;
    type Mode;
    type Deadlines;
    type State;
    type Evidence: event::Evidence;
}

impl<'d, ID: Identity> Http<'d, ID> for () {
    type Router = ();
    type Tasks = ();
    type Limits = ();
    type Execution = ();
    type Mode = mode::Disabled;
    type Deadlines = ();
    type State = ();
    type Evidence = event::Ignore;
}

impl<'d, ID: Identity + 'd, R, M, D> Http<'d, ID> for (R, M, D)
where
    R: task::Worker<'d, ID>,
    D: timers::Policy<'d>,
{
    type Router = R;
    type Tasks = registry::Table;
    type Limits = server::Config;
    type Execution = R::Work;
    type Mode = M;
    type Deadlines = D;
    type State = task::State<'d, ID, R, D>;
    type Evidence = event::Retirement;
}

#[pin_project::pin_project]
pub struct App<
    'd,
    ID: Identity,
    A: Spec<'d, G>,
    W: wire::Spec = wire::Identity,
    F = failures::Close,
    B = segments::raw::Data<'d, (), Infallible>,
    H: Http<'d, ID> = (),
    G = (),
> {
    #[pin]
    pub(in crate::server) router: H::Router,
    pub(in crate::server) tasks: <H as Http<'d, ID>>::Tasks,
    pub(in crate::server) plan:
        server::Plan<Budget, H::Limits, config::Validated<crate::ServerRole>>,
    pub(in crate::server) execution: H::Execution,
    pub(in crate::server) mode: H::Mode,
    pub(in crate::server) deadlines: H::Deadlines,
    pub(in crate::server) app: A,
    pub(in crate::server) fault: F,
    pub(in crate::server) wire: marker::PhantomData<fn() -> (W, B, G, &'d ())>,
}

impl<'d, ID: Identity, A: Spec<'d, G>, W: wire::Spec + 'd, F, B, G> App<'d, ID, A, W, F, B, (), G> {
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
            plan: server::Plan {
                config: (),
                receive: Budget::new(per, minimum),
                protocol: machine,
            },
            execution: (),
            mode: mode::Disabled,
            deadlines: (),
            app,
            fault,
            wire: marker::PhantomData,
        })
    }

    pub(super) fn resume<'w>(
        &mut self,
        state: &mut State<'d, ID, A, (), G>,
        conn: &mut Context<'_, 'w, 'd, ID, A, W, B, G>,
        driver: &mut driver::Local<'d>,
        egress: schedule::Egress,
        source: Option<&mut Turn<'_, 'w, 'd, W>>,
    ) -> Result<drain::Progress, app::Error<A::Failure>>
    where
        'd: 'w,
        A: app::Spec<'d, G>,
        B: data::raw::Payload<'d>,
        F: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    {
        let owner = conn.id();
        let work = conn.work();
        let wake = conn.wake_target();
        let mut http = ();
        let mut read = Read::<A, event::Ignore, _, (), _, G> {
            connection: &mut state.carrier,
            http: &mut http,
            turn: app::Turn::new(owner, work, wake, driver),
            egress,
            report: &mut self.fault,
        };
        match source {
            Some(source) => read.read(&mut self.app, &mut state.app, source),
            None => read.resume::<W>(&mut self.app, &mut state.app),
        }
    }

    pub(super) fn fail(
        &mut self,
        state: &mut State<'d, ID, A, (), G>,
        conn: &mut Context<'_, '_, 'd, ID, A, W, B, G>,
        driver: &mut driver::Local<'d>,
        error: app::Error<A::Failure>,
    ) where
        A: app::Spec<'d, G>,
        B: data::raw::Payload<'d>,
        segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<B>,
        F: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    {
        let code = <F as Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>>::failed(
            &mut self.fault,
            conn.id(),
            error,
        );
        if let Err((cause, _)) =
            transfer::finish(state, conn, driver, Some(code), &mut mode::Disabled)
        {
            app::report(
                &mut self.fault,
                conn.id(),
                &cause,
            );
        }
    }

    pub(super) fn activate<'w, T>(
        &mut self,
        state: &mut State<'d, ID, A, (), G>,
        conn: &mut Context<'_, 'w, 'd, ID, A, W, B, G>,
        driver: &mut driver::Local<'d>,
        egress: schedule::Egress,
        mut source: Option<&mut Turn<'_, 'w, 'd, W>>,
    ) where
        'd: 'w,
        A: app::Spec<'d, G>,
        B: data::raw::Payload<'d>,
        segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<B>,
        F: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
        T: modes::Deadline<'d, ID, A, W, F, B, G>,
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

impl<'w, 'd: 'w, ID: Identity, A, W, F, B, G> handler::Application<'w, 'd, ID>
    for App<'d, ID, A, W, F, B, (), G>
where
    A: app::Service<'d, G>,
    F: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    A::Timing: modes::Deadline<'d, ID, A, W, F, B, G>,
    B: data::raw::Payload<'d> + 'd,
    segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<B>,
    W: wire::Spec + 'd,
{
    type Conn = State<'d, ID, A, (), G>;
    type Build = runtime::Build<A::Build>;
    type Wire = W;
    type WireFailure = Self;
    type Egress = B;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<A::Egress>;
    type Input = receive::Scoped<true>;
    const NOTIFY: bool = true;

    fn is_blocked(
        self: pin::Pin<&Self>,
        state: &Self::Conn,
        _: conn::Ref<'_, 'w, 'd, ID, W>,
        pending: egress::Pending,
    ) -> bool {
        state.carrier.is_blocked()
            && (state.carrier.queued() != 0 || matches!(pending, egress::Pending::Present))
    }

    fn timing(&self) -> handler::Timing {
        <A::Timing as modes::Deadline<'d, ID, A, W, F, B, G>>::TIMING
    }

    fn timeout<'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: conn::Ctx<'e, 'w, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        <A::Timing as modes::Deadline<'d, ID, A, W, F, B, G>>::timeout(
            self.get_mut(),
            state,
            &mut conn,
            driver,
        )
    }

    fn drain<'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: conn::Ctx<'e, 'w, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Drain {
        state.begin_drain();
        if let Err((cause, _)) =
            transfer::finish(state, &mut conn, driver, None, &mut mode::Disabled)
        {
            app::report(
                &mut self.get_mut().fault,
                conn.id(),
                &cause,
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
            &this.plan.protocol,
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
        conn: conn::Ref<'_, 'w, 'd, ID, W>,
    ) -> CloseGate {
        if state.carrier.queued() == 0 || conn.is_terminal() {
            CloseGate::Immediate
        } else {
            CloseGate::Deferred
        }
    }

    fn activate<'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: conn::Ctx<'e, 'w, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Local<'d>,
    ) {
        self.get_mut().activate::<A::Timing>(
            state,
            &mut conn,
            driver,
            schedule::Egress::Unchanged,
            None,
        );
    }

    fn close(self: pin::Pin<&mut Self>, state: &mut Self::Conn, owner: conn::Id<'d, ID>) {
        let this = self.get_mut();
        app::Service::close(&mut this.app, &mut state.app, &mut state.carrier, owner);
    }

    fn send<'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: conn::Ctx<'e, 'w, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Local<'d>,
    ) {
        self.get_mut().activate::<A::Timing>(
            state,
            &mut conn,
            driver,
            schedule::Egress::Released,
            None,
        );
    }

    fn retention(&self) -> Budget {
        self.plan.receive
    }

    fn receive<'s, 'e, I: bytes::TryRetain>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: conn::Ctx<'e, 'w, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        chunk: scoped::Input<'s, 'w, 'd, W>,
        driver: &mut driver::Local<'d>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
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

impl<'d, ID: Identity, T: task::raw::SyncCases<'d>, W: wire::Spec + 'd, F, B>
    App<'d, ID, Route<T>, W, F, B>
{
    pub fn try_sync(route: T, plan: server::Plan, fault: F) -> Result<Self, config::Error> {
        let machine = config::Validated::new(plan.build()?)?;
        let minimum = plan.resident_len();
        let route = Route {
            router: route,
            limits: plan.config(),
        };
        let layout = app::Spec::layout(&route);
        Self::from_machine(route, layout, machine, minimum, fault)
    }
}

impl<'d, ID: Identity + 'd, R, W, M, D, P, A, G>
    App<'d, ID, A, W, P, segments::raw::Data<'d, (), Infallible>, (R, M, D), G>
where
    R: task::raw::Cases<'d, ID>,
    A: app::Select<'d, R, G>,
    W: wire::Spec + 'd,
    D: timers::Policy<'d>,
{
    pub(in crate::server) fn try_task(
        router: R,
        mut plan: server::Plan<Budget>,
        task_cap: usize,
        mode: M,
        timers: D,
        fault: P,
        service: A,
    ) -> Result<Self, Failure<Infallible>> {
        plan.protocol.local_settings.enable_connect_protocol =
            <R as duplex::Application<'d>>::CONNECT;
        let quota = capacity::Count::try_from(task_cap).map_err(Failure::TaskCapacity)?;
        let Some(quota) = quota.nonzero() else {
            return Err(Failure::ZeroTaskCapacity);
        };
        let tasks = registry::Table::new(quota);
        Ok(Self {
            router,
            tasks,
            plan: server::Plan {
                config: plan.config,
                receive: plan.receive,
                protocol: config::Validated::new(plan.protocol).map_err(Failure::Protocol)?,
            },
            execution: Default::default(),
            mode,
            deadlines: timers,
            app: service,
            fault,
            wire: marker::PhantomData,
        })
    }

    fn flush<C: output::State<'d>>(
        state: &mut C,
        conn: &mut Ctx<
            '_,
            '_,
            'd,
            ID,
            W,
            segments::raw::Data<'d, (), Infallible>,
            M::Tag,
            exec::Guaranteed<A::Egress>,
        >,
        driver: &mut driver::Local<'d>,
        error: Option<numbers::ErrorCode>,
        mode: &mut M,
        fault: &mut P,
    ) where
        M: Transport<'d, ID>,
        P: Fault<'d, W, A::Failure, ID, task::Build<A::Build>>,
    {
        if let Err((cause, _)) = transfer::finish(state, conn, driver, error, mode) {
            if A::ENABLED {
                app::report(fault, conn.id(), &cause);
            } else {
                mode.diagnostic(&cause);
            }
        }
    }

    fn fail<C: output::State<'d>>(
        state: &mut C,
        conn: &mut Ctx<
            '_,
            '_,
            'd,
            ID,
            W,
            segments::raw::Data<'d, (), Infallible>,
            M::Tag,
            exec::Guaranteed<A::Egress>,
        >,
        driver: &mut driver::Local<'d>,
        error: app::Error<A::Failure>,
        mode: &mut M,
        fault: &mut P,
    ) where
        M: Transport<'d, ID>,
        P: Fault<'d, W, A::Failure, ID, task::Build<A::Build>>,
    {
        let code = match error {
            app::Error::Connection(ref cause) if !A::ENABLED => {
                mode.diagnostic(cause);
                cause.code()
            }
            cause => fault.failed(conn.id(), cause),
        };
        Self::flush(state, conn, driver, Some(code), mode, fault);
    }

    fn arm<C: output::State<'d>>(
        state: &mut C,
        conn: &mut Ctx<
            '_,
            '_,
            'd,
            ID,
            W,
            segments::raw::Data<'d, (), Infallible>,
            M::Tag,
            exec::Guaranteed<A::Egress>,
        >,
        driver: &mut driver::Local<'d>,
        arm: Result<(), deadline::Error>,
        mode: &mut M,
        fault: &mut P,
    ) -> ControlFlow<()>
    where
        M: Transport<'d, ID>,
        P: Fault<'d, W, A::Failure, ID, task::Build<A::Build>>,
    {
        match arm {
            Ok(()) => ControlFlow::Continue(()),
            Err(cause) => {
                conn.reject_deadline(cause);
                Self::flush(
                    state,
                    conn,
                    driver,
                    Some(numbers::ErrorCode::InternalError),
                    mode,
                    fault,
                );
                ControlFlow::Break(())
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, R, W, M, D, P, A, G> handler::Application<'w, 'd, ID>
    for App<'d, ID, A, W, P, segments::raw::Data<'d, (), Infallible>, (R, M, D), G>
where
    R: task::raw::Cases<'d, ID>,
    A: app::Select<'d, R, G>,
    W: wire::Spec + 'd,
    M: Transport<'d, ID>,
    D: timers::Policy<'d>,
    P: Fault<'d, W, A::Failure, ID, task::Build<A::Build>>,
{
    type Conn = State<'d, ID, A, (R, M, D), G>;
    type Build = task::Build<A::Build>;
    type Wire = W;
    type WireFailure = Self;
    type Egress = segments::raw::Data<'d, (), Infallible>;
    type EgressTag = M::Tag;
    type EgressMode = exec::Guaranteed<A::Egress>;
    type Input = receive::Scoped<true>;
    const NOTIFY: bool = true;

    fn released(
        self: pin::Pin<&mut Self>,
        conn: Id<'d, ID>,
        egress: slot::Occupied<'_, Self::Egress>,
        tag: Self::EgressTag,
        cause: handler::Disposition,
    ) {
        let this = self.project();
        if let Some(effect) = <M as Transport<'d, ID>>::release(egress, tag, cause) {
            owners::Projection::new(this.mode).apply(Effect::new(
                exchange::Id::new(conn, *effect.key()),
                effect.charge(),
                effect.change(),
            ));
        }
    }

    fn is_blocked(
        self: pin::Pin<&Self>,
        current: &Self::Conn,
        _: Ref<'_, 'w, 'd, ID, W>,
        pending: egress::Pending,
    ) -> bool {
        current.carrier.is_blocked()
            && (current.carrier.queued() != 0 || matches!(pending, egress::Pending::Present))
    }

    fn deadline(self: pin::Pin<&Self>, _: clock::Clock<'_, 'd>) -> Option<clock::Deadline<'d>> {
        None
    }

    fn timing(&self) -> handler::Timing {
        if D::ENABLED || A::ENABLED {
            handler::Timing::Managed
        } else {
            handler::Timing::default()
        }
    }

    fn timeout<'e>(
        self: pin::Pin<&mut Self>,
        current: &mut Self::Conn,
        mut conn: Ctx<'e, 'w, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        let mut this = self.project();
        let service = this.app;
        let fault = this.fault;
        let limits = this.plan.config;
        let id = conn.id();
        if !D::ENABLED && !A::ENABLED {
            return handler::Timeout::Discard;
        }
        let parent = conn.wake_target();
        let work = conn.work();
        let now = driver.driver_ref().clock().now();
        let turn = 'deadline: {
            let state = &mut *current;
            let mut mode =
                Projection::new(this.mode, &mut state.http.deadlines, now, this.deadlines);
            let book = &mut state.http.book;
            let carrier = &mut state.carrier;
            let turn = expiry::apply(
                mode.poll_due(),
                this.router.as_mut(),
                this.tasks,
                id,
                &mut state.http.task_index,
                book,
                carrier,
                &mut mode,
            );
            if A::ENABLED && matches!(turn, Deadline::Ready) {
                let mut run = (
                    this.router.as_mut(),
                    this.tasks,
                    &mut state.http.task_index,
                    book,
                    &mut mode,
                    limits,
                );
                let turn = app::Turn::new(id, work, parent, driver);
                let progress = match (input::Read::<A, event::Retirement, _, _, _, G> {
                    connection: carrier,
                    http: &mut run,
                    turn,
                    egress: schedule::Egress::Unchanged,
                    report: &mut *fault,
                })
                .drain(service, &mut state.app, false)
                {
                    Ok(progress) => progress,
                    Err(error) => break 'deadline Err(error),
                };
                if progress.is_exhausted() {
                    parent.wake();
                }
            }
            let (_, error) = mode.finish();
            match error {
                Some(error) => Err(app::Error::Connection(Error::Deadline(error))),
                None => Ok(turn),
            }
        };
        let turn = match turn {
            Ok(turn) => turn,
            Err(error) => {
                Self::fail(current, &mut conn, driver, error, this.mode, fault);
                return handler::Timeout::CloseAfter;
            }
        };
        let due = A::deadline(
            service,
            &current.app,
            this.deadlines,
            &mut current.http.deadlines,
        );
        if matches!(turn, Deadline::Wake | Deadline::Expired) {
            conn.wake_target().wake();
        }
        if matches!(turn, Deadline::Critical) {
            Self::fail(
                current,
                &mut conn,
                driver,
                Error::CriticalDeadline.into(),
                this.mode,
                fault,
            );
            return handler::Timeout::CloseAfter;
        }
        let state = &mut *current;
        let drain = state.finish_drain(A::activity(&state.app));
        if current.carrier.queued() != 0 || matches!(drain, handler::Drain::Complete) {
            Self::flush(current, &mut conn, driver, None, this.mode, fault);
        }
        let update = due.map_or(handler::Deadline::Clear, handler::Deadline::Arm);
        handler::Timeout::Continue(update)
    }

    fn drain<'e>(
        self: pin::Pin<&mut Self>,
        current: &mut Self::Conn,
        mut conn: Ctx<'e, 'w, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Drain {
        let this = self.project();
        let done = {
            let state = &mut *current;
            let activity = state.activity(A::activity(&state.app));
            let drain = state.carrier.control().drain(activity);
            match (drain, state.carrier.status().lifecycle().is_closing()) {
                (ops::Drain::Complete, _) | (ops::Drain::Pending, true) => handler::Drain::Complete,
                (ops::Drain::Pending, false) => handler::Drain::Pending,
            }
        };
        if current.carrier.queued() != 0 {
            Self::flush(current, &mut conn, driver, None, this.mode, this.fault);
        }
        done
    }

    fn connection(self: pin::Pin<&Self>, seed: &random::Seed) -> Result<Self::Conn, Self::Build> {
        let this = self.get_ref();
        let config = &this.plan.protocol;
        let domain = config.stream_count();
        let timers =
            timers::Policy::state(&this.deadlines, domain).map_err(task::Build::Deadlines)?;
        let capacity = app::Capacity::new(domain, config.data_events().raw());
        let carrier =
            machine::Connection::from_runtime(config, hash::Seed::new(seed), PrefacePhase::Magic)
                .map_err(task::Build::Connection)?;
        let book = task::raw::Requests {
            requests: schedule::Runtime::try_bounded(domain, domain).map_err(task::Build::Book)?,
            body_credit: credit::raw::Account::new(),
        };
        Ok(State {
            carrier,
            http: task::State {
                book,
                task_index: direct::Table::try_new(domain).map_err(task::Build::Tasks)?,
                deadlines: timers,
            },
            app: this.app.state(capacity).map_err(task::Build::Service)?,
        })
    }

    fn build_failed(self: pin::Pin<&mut Self>, cause: Self::Build) {
        let this = self.project();
        if A::ENABLED {
            this.fault.construction(cause);
            return;
        }
        let cause: task::Build = match cause {
            task::Build::Service(cause) => {
                this.fault.construction(task::Build::Service(cause));
                return;
            }
            task::Build::Connection(cause) => task::Build::Connection(cause),
            task::Build::Book(cause) => task::Build::Book(cause),
            task::Build::Tasks(cause) => task::Build::Tasks(cause),
            task::Build::Deadlines(cause) => task::Build::Deadlines(cause),
        };
        this.mode.diagnostic(&cause);
    }

    fn close_gate(
        self: pin::Pin<&Self>,
        current: &Self::Conn,
        conn: Ref<'_, 'w, 'd, ID, W>,
    ) -> CloseGate {
        if current.carrier.queued() == 0 || conn.is_terminal() {
            CloseGate::Immediate
        } else {
            CloseGate::Deferred
        }
    }

    fn accept<'e>(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        conn: Ctx<'e, 'w, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
    ) -> receive::Outcome {
        let this = self.project();
        let id = conn.id();
        let owner = owner::Owner::from(id);
        if let Err(cause) = R::register(this.router.as_ref(), owner) {
            life::Mode::diagnostic(this.mode, &cause);
            return receive::Outcome::Failed(receive::Failure::Contract);
        }
        this.mode.observe(life::Event::SessionOpened(id));
        receive::Outcome::Continue
    }

    fn activate<'e>(
        self: pin::Pin<&mut Self>,
        current: &mut Self::Conn,
        mut conn: Ctx<'e, 'w, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Local<'d>,
    ) {
        let this = self.project();
        let mut router = this.router;
        let tasks = this.tasks;
        let limits = &this.plan.config;
        let exec = this.execution;
        let mode = this.mode;
        let timers = this.deadlines;
        let service = this.app;
        let fault = this.fault;
        let id = conn.id();
        let parent = conn.wake_target();
        let work = conn.work();
        let scope = owner::Scope::Exact(owner::Owner::from(id));
        let task = R::has_work(router.as_ref(), scope);
        let now = driver.driver_ref().clock().now();
        let (mut result, expiry, change, failure) = {
            let state = &mut *current;
            let builds = !state.http.book.requests.is_vacant(Index::<9>::at::<7>());
            let input = A::ENABLED || state.carrier.has_event() || state.carrier.is_blocked();
            let output = state.http.book.requests.has_runnable();
            let mut mode = Projection::new(mode, &mut state.http.deadlines, now, timers);
            let book = &mut state.http.book;
            let carrier = &mut state.carrier;
            let index = &mut state.http.task_index;
            let expiry = expiry::apply(
                mode.poll_due(),
                router.as_mut(),
                tasks,
                id,
                index,
                book,
                carrier,
                &mut mode,
            );
            let next = if matches!(expiry, Deadline::Ready) {
                let drive = (
                    router.as_mut(),
                    tasks,
                    index,
                    &mut *book,
                    &mut mode,
                    *limits,
                );
                let ready = turn::Ready {
                    build: builds,
                    task,
                    input,
                    output,
                };
                let mut work = turn::Turn {
                    http: drive,
                    turn: app::Turn::new(id, work, parent, &mut *driver),
                    connection: carrier,
                    ready,
                    service,
                    state: &mut state.app,
                    fault,
                };
                R::Work::admit::<_, W, _, _, G>(exec, &mut work)
            } else {
                quota::Admission::Empty
            };
            let result = match next {
                quota::Admission::Item(Ok(turn::Outcome::Account)) => {
                    <R::Work as Schedule<'d, ID, R>>::account(exec);
                    R::wake(router.as_mut(), scope);
                    Ok(())
                }
                quota::Admission::Item(Ok(turn::Outcome::Wake)) => {
                    R::wake(router.as_mut(), scope);
                    Ok(())
                }
                quota::Admission::Item(Ok(turn::Outcome::Idle))
                | quota::Admission::Empty
                | quota::Admission::Exhausted => Ok(()),
                quota::Admission::Item(Err(error)) => Err(error),
            };
            mode.observe_head(carrier);
            if result.is_ok() {
                book.wakes::<ID, A, G>(carrier, parent, &mut state.app);
            }
            let (change, error) = mode.finish();
            if <R::Work as Schedule<'d, ID, R>>::is_ready(book, carrier, limits.max_outbound_bytes)
            {
                parent.wake();
            }
            (result, expiry, change, error)
        };
        if let (Err(error), None) = (&result, &failure)
            && input::pending(current, &mut conn, error)
        {
            result = Ok(());
        }
        if (A::ENABLED && result.is_ok())
            || (!A::ENABLED && matches!(change, timers::Change::Changed))
        {
            let deadline = A::deadline(service, &current.app, timers, &mut current.http.deadlines);
            let arm = try_sync(deadline, &mut conn);
            if Self::arm(current, &mut conn, driver, arm, mode, fault).is_break() {
                return;
            }
        }
        let result = match failure {
            Some(error) => Err(app::Error::Connection(Error::Deadline(error))),
            None => result,
        };
        let error = if matches!(expiry, Deadline::Critical) {
            Some(Error::CriticalDeadline.into())
        } else {
            result.err()
        };
        if let Some(error) = error {
            Self::fail(current, &mut conn, driver, error, mode, fault);
            return;
        }
        if matches!(expiry, Deadline::Wake) {
            parent.wake();
        }
        if matches!(expiry, Deadline::Expired) {
            if current.carrier.queued() != 0 {
                Self::flush(current, &mut conn, driver, None, mode, fault);
            }
            parent.wake();
            return;
        }
        let state = &mut *current;
        let drain = state.finish_drain(A::activity(&state.app));
        if current.carrier.queued() != 0 || matches!(drain, handler::Drain::Complete) {
            Self::flush(current, &mut conn, driver, None, mode, fault);
        }
    }

    fn close(self: pin::Pin<&mut Self>, current: &mut Self::Conn, id: Id<'d, ID>) {
        use crate::server::response;

        let mut this = self.project();
        this.app
            .closing(&mut current.app, &mut current.carrier, id, this.mode);
        let state = &mut *current;
        let index = &mut state.http.task_index;
        if !index.is_empty() {
            for at in 0..index.capacity() {
                let Some(stream) = index.key_at(at) else {
                    continue;
                };
                let Some(task) = this.tasks.take_stream(index, stream) else {
                    continue;
                };
                R::cancel(
                    this.router.as_mut(),
                    task,
                    exchange::Id::new(id, stream),
                    this.mode,
                );
                if state.http.book.requests.entry(stream).is_none() {
                    exchange::Id::new(id, stream).retire(this.mode, life::Outcome::Cancelled);
                }
            }
            index.clear();
        }
        if let Err(cause) = R::try_retire(this.router.as_ref(), owner::Owner::from(id)) {
            life::Mode::diagnostic(this.mode, &cause);
        }
        while let Some(ready) = state.carrier.ready() {
            if let Some(cause) = ready.rejection() {
                life::Mode::diagnostic(this.mode, cause);
            }
            let event = drain::Ready::take(ready);
            let write = match event {
                Event::Retired(write) => Some(write),
                Event::Reset { retired: write, .. } => write,
                _ => None,
            };
            if let Some(write) = write {
                write.release(this.mode, id, cause::Staging::PeerRetired);
            }
        }
        let book = &mut state.http.book;
        if !book.requests.is_empty() {
            for index in 0..book.requests.capacity() {
                let Some(entry) = book.requests.entry_at_mut(index) else {
                    continue;
                };
                let stream = entry.key();
                unsafe {
                    response::raw::entry::<_, _, _, _, 9, false, true>(
                        entry.into_inner(),
                        &mut book.body_credit,
                        &mut state.carrier,
                        id,
                        stream,
                        this.mode,
                        numbers::ErrorCode::NoError,
                    );
                }
                exchange::Id::new(id, stream).retire(this.mode, life::Outcome::Cancelled);
            }
        }
        state.carrier.transfer().discard(id, this.mode);
    }

    fn retention(&self) -> Budget {
        self.plan.receive
    }

    fn receive<'s, 'e, I: bytes::TryRetain>(
        self: pin::Pin<&mut Self>,
        current: &mut Self::Conn,
        mut conn: Ctx<'e, 'w, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        chunk: scoped::Input<'s, 'w, 'd, W>,
        driver: &mut driver::Local<'d>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        let id = conn.id();
        let parent = conn.wake_target();
        let work = conn.work();
        let mut this = self.project();
        let limits = this.plan.config;
        let mut source = input::Turn::<W>::new(chunk);
        let now = driver.driver_ref().clock().now();
        let (mut result, pending, change, fault) = {
            let state = &mut *current;
            let mut mode =
                Projection::new(this.mode, &mut state.http.deadlines, now, this.deadlines);
            let book = &mut state.http.book;
            let carrier = &mut state.carrier;
            let index = &mut state.http.task_index;
            let expiry = expiry::apply(
                mode.poll_due(),
                this.router.as_mut(),
                this.tasks,
                id,
                index,
                book,
                carrier,
                &mut mode,
            );
            let result = 'events: {
                match expiry {
                    Deadline::Ready => {}
                    Deadline::Critical => {
                        break 'events Err(app::Error::Connection(Error::CriticalDeadline));
                    }
                    Deadline::Expired | Deadline::Wake => break 'events Ok(expiry),
                }
                let mut run = (
                    this.router.as_mut(),
                    this.tasks,
                    index,
                    &mut *book,
                    &mut mode,
                    limits,
                );
                let result = {
                    let turn = app::Turn::new(id, work, parent, driver);
                    input::Read::<A, event::Retirement, _, _, _, G> {
                        connection: carrier,
                        http: &mut run,
                        turn,
                        egress: schedule::Egress::Unchanged,
                        report: &mut *this.fault,
                    }
                    .read(this.app, &mut state.app, &mut source)
                };
                if source.is_failed() {
                    return source.settle();
                }
                run.4.observe_head(carrier);
                let progress = match result {
                    Ok(progress) => progress,
                    Err(error)
                        if error.connection().is_some_and(Error::is_pressure)
                            && carrier.is_blocked()
                            && (carrier.queued() != 0
                                || <R::Work as Schedule<'d, ID, R>>::is_ready(
                                    run.3,
                                    carrier,
                                    limits.max_outbound_bytes,
                                )) =>
                    {
                        drain::Progress::default()
                    }
                    Err(error) => break 'events Err(error),
                };
                let scope = owner::Scope::Exact(owner::Owner::from(id));
                if progress.is_exhausted() {
                    parent.wake();
                } else if R::has_work(run.0.as_ref(), scope)
                    && run
                        .3
                        .batch::<ID, _, A, G, _>(
                            run.0.as_mut(),
                            carrier,
                            run.1,
                            run.2,
                            run.4,
                            run.5,
                            &mut app::Turn::new(id, work, parent, driver),
                            this.fault,
                        )
                        .is_exhausted()
                {
                    parent.wake();
                }
                run.3.wakes::<ID, A, G>(carrier, parent, &mut state.app);
                Ok(expiry)
            };
            let (change, fault) = mode.finish();
            let pending = <R::Work as Schedule<'d, ID, R>>::is_ready(
                book,
                carrier,
                limits.max_outbound_bytes,
            );
            (result, pending, change, fault)
        };
        if let (Err(error), None) = (&result, &fault)
            && input::pending(current, &mut conn, error)
        {
            result = Ok(Deadline::Ready);
        }
        let arm = if (A::ENABLED && result.is_ok())
            || (!A::ENABLED && matches!(change, timers::Change::Changed))
        {
            let deadline = A::deadline(
                this.app,
                &current.app,
                this.deadlines,
                &mut current.http.deadlines,
            );
            Some(try_sync(deadline, &mut conn))
        } else {
            None
        };
        if let Some(fault) = fault {
            result = Err(app::Error::Connection(Error::Deadline(fault)));
        }
        if matches!(&result, Ok(Deadline::Wake)) {
            parent.wake();
        }
        if pending {
            parent.wake();
        }
        let scope = owner::Scope::Exact(owner::Owner::from(id));
        R::wake(this.router.as_mut(), scope);
        if let Some(arm) = arm
            && Self::arm(current, &mut conn, driver, arm, this.mode, this.fault).is_break()
        {
            return Ok(receive::Outcome::Continue);
        }
        if result.is_err() {
            source.discard();
        }
        if result.is_ok() {
            let state = &mut *current;
            state.finish_drain(A::activity(&state.app));
        }
        match result {
            Ok(_) => Self::flush(current, &mut conn, driver, None, this.mode, this.fault),
            Err(error) => Self::fail(current, &mut conn, driver, error, this.mode, this.fault),
        }
        source.settle()
    }

    fn retired(
        self: pin::Pin<&mut Self>,
        state: &mut State<'d, ID, A, (R, M, D), G>,
        conn: conn::Retired<'_, 'd, ID>,
    ) {
        let this = self.project();
        let id = conn.id();
        let Some(observer) = life::Mode::observer(this.mode) else {
            return;
        };
        let count = state.http.task_index.len();
        let book = &state.http.book;
        let held = book.body_credit.retained();
        let empty = book.requests.is_empty();
        let req_ok = empty && count == 0;
        let res_ok = empty && state.carrier.queued() == 0;
        life::Observer::audit(
            observer,
            id,
            audit::Snapshot::default()
                .request(
                    book.requests.len(),
                    held.bytes(),
                    held.chunks().into_raw() as usize,
                    usize::from(!book.requests.is_vacant(Index::<9>::at::<7>())),
                )
                .owner_bytes(usize::from(!req_ok))
                .owners(usize::from(!req_ok))
                .task(count, count, 0)
                .streams(0, 0, usize::from(count != 0))
                .wire_bytes(0)
                .stage_bytes(usize::from(!res_ok)),
        );
        life::Observer::observe(observer, life::Event::SessionClosed(id));
    }

    fn send<'e>(
        self: pin::Pin<&mut Self>,
        current: &mut Self::Conn,
        mut conn: Ctx<'e, 'w, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Local<'d>,
    ) {
        let limits = self.as_ref().get_ref().plan.config;
        let mut this = self.project();
        let service = this.app;
        let fault = this.fault;
        let id = conn.id();
        let parent = conn.wake_target();
        let work = conn.work();
        let scope = owner::Scope::Exact(owner::Owner::from(id));
        let tasks = R::has_work(this.router.as_ref(), scope);
        let now = driver.driver_ref().clock().now();
        let result = 'egress: {
            let state = &mut *current;
            if A::ENABLED {
                A::released(&mut state.app, &mut state.http.book.requests);
            }
            let input = state.carrier.has_event() || state.carrier.is_blocked();
            let mut mode =
                Projection::new(this.mode, &mut state.http.deadlines, now, this.deadlines);
            let book = &mut state.http.book;
            let carrier = &mut state.carrier;
            let mut run = (
                this.router.as_mut(),
                this.tasks,
                &mut state.http.task_index,
                book,
                &mut mode,
                limits,
            );
            let due = expiry::apply(
                run.4.poll_due(),
                run.0.as_mut(),
                run.1,
                id,
                run.2,
                run.3,
                carrier,
                run.4,
            );
            if matches!(due, Deadline::Ready) {
                if A::ENABLED {
                    let turn = app::Turn::new(id, work, parent, driver);
                    let progress = match (input::Read::<A, event::Retirement, _, _, _, G> {
                        connection: carrier,
                        http: &mut run,
                        turn,
                        egress: schedule::Egress::Unchanged,
                        report: &mut *fault,
                    })
                    .drain(service, &mut state.app, false)
                    {
                        Ok(progress) => progress,
                        Err(error) => break 'egress Err(error),
                    };
                    if progress.is_exhausted() {
                        parent.wake();
                    }
                }
                let local = <R::Work as Schedule<'d, ID, R>>::has_local(
                    run.3,
                    carrier,
                    limits.max_outbound_bytes,
                );
                if !A::ENABLED {
                    run.3.flow_wakes(carrier);
                    A::released(&mut state.app, &mut run.3.requests);
                }
                let mut bindings = (run.0.as_mut(), &mut *run.1, &mut *run.2, parent);
                match (local, tasks, input) {
                    (false, false, false) => run.3.pump::<_, _, _, _, _, _, false>(
                        carrier,
                        id,
                        &mut bindings,
                        limits,
                        work,
                        run.4,
                        fault,
                    ),
                    _ => run.3.pump::<_, _, _, _, _, _, true>(
                        carrier,
                        id,
                        &mut bindings,
                        limits,
                        work,
                        run.4,
                        fault,
                    ),
                };
            }
            run.3.wakes::<ID, A, G>(carrier, parent, &mut state.app);
            let local = <R::Work as Schedule<'d, ID, R>>::has_local(
                run.3,
                carrier,
                limits.max_outbound_bytes,
            );
            let active =
                carrier.has_event() || carrier.is_blocked() || run.3.requests.has_runnable();
            let wake = local || input || active;
            let (change, error) = mode.finish();
            Ok((wake, due, change, error))
        };
        let (wake, due, change, error) = match result {
            Ok(result) => result,
            Err(cause) => {
                Self::fail(current, &mut conn, driver, cause, this.mode, fault);
                return;
            }
        };
        if A::ENABLED || matches!(change, timers::Change::Changed) {
            let next = A::deadline(
                service,
                &current.app,
                this.deadlines,
                &mut current.http.deadlines,
            );
            let arm = try_sync(next, &mut conn);
            if Self::arm(current, &mut conn, driver, arm, this.mode, fault).is_break() {
                return;
            }
        }
        let error = match (error, due) {
            (Some(error), _) => Some(Error::Deadline(error)),
            (None, Deadline::Critical) => Some(Error::CriticalDeadline),
            _ => None,
        };
        if let Some(error) = error {
            Self::fail(current, &mut conn, driver, error.into(), this.mode, fault);
            return;
        }
        let drain = {
            let state = &mut *current;
            state.finish_drain(A::activity(&state.app))
        };
        if current.carrier.queued() != 0 || matches!(drain, handler::Drain::Complete) {
            Self::flush(current, &mut conn, driver, None, this.mode, fault);
        }
        if matches!(due, Deadline::Expired) {
            if A::ENABLED || wake {
                parent.wake();
            }
            return;
        }
        if tasks {
            R::wake(this.router.as_mut(), scope);
        }
        if wake || matches!(due, Deadline::Wake) {
            parent.wake();
        }
    }
}

impl<'w, 'd: 'w, ID: Identity, A, W, F, B, H, G>
    failures::Policy<'w, 'd, App<'d, ID, A, W, F, B, H, G>, ID> for App<'d, ID, A, W, F, B, H, G>
where
    A: Spec<'d, G>,
    W: wire::Spec + 'd,
    H: Http<'d, ID>,
    Self: handler::Application<'w, 'd, ID, Wire = W>,
    F: Fault<'d, W, A::Failure, ID, <Self as handler::Application<'w, 'd, ID>>::Build>,
{
    fn open_failed(app: pin::Pin<&mut Self>, cause: open::Error<'w, W>) {
        app.project().fault.open(cause);
    }

    fn wire_failed<'e>(
        app: pin::Pin<&mut Self>,
        _: &mut <Self as handler::Application<'w, 'd, ID>>::Conn,
        conn: conn::Ctx<
            'e,
            'w,
            'd,
            ID,
            W,
            <Self as handler::Application<'w, 'd, ID>>::Egress,
            <Self as handler::Application<'w, 'd, ID>>::EgressTag,
            <Self as handler::Application<'w, 'd, ID>>::EgressMode,
        >,
        cause: terminal::Error<'w, W>,
    ) {
        app.project().fault.wire(conn.id(), cause);
    }
}

#[doc(hidden)]
pub struct Route<R> {
    router: R,
    limits: server::Config,
}

impl<'d, R: task::raw::SyncCases<'d>> app::Spec<'d, ()> for Route<R> {
    type Failure = Infallible;
    type Fields = R::Plan;
    type Egress = R::Egress;
    type State = task::raw::Requests<'d, R, 7>;
    type Timing = timing::Off;
    type Build = alloc::Error;

    fn layout(&self) -> app::Layout {
        app::Layout::new(
            config::DEFAULT_STREAM_CAPACITY,
            self.limits.max_connection_body_bytes,
        )
    }

    fn state(&self, capacity: app::Capacity) -> Result<Self::State, Self::Build> {
        let domain = capacity.streams();
        Ok(task::raw::Requests {
            requests: schedule::Runtime::try_bounded(domain, domain)?,
            body_credit: credit::raw::Account::new(),
        })
    }

    fn is_request(_: &<Self::Fields as section::Policy>::Block) -> bool {
        true
    }

    fn drive<'a, 'work, E, O, H, P>(
        &mut self,
        state: &mut Self::State,
        read: &mut Read<'a, 'work, 'd, Self, E, O, H, P, ()>,
    ) -> Result<drain::Progress, app::Error<Self::Failure>>
    where
        E: event::Evidence,
        O: Copy,
        P: app::Diagnostic<Self::Failure, O>,
        Read<'a, 'work, 'd, Self, E, O, H, P, ()>: Drain<'d, App = Self, Router = (), Evidence = E>,
    {
        use crate::server::runtime::Event;

        let owner = read.turn.owner();
        let work = read.turn.work();
        let mut bindings = &self.router;
        let mode = &mut mode::Disabled;
        let egress = replace(&mut read.egress, schedule::Egress::Unchanged);
        if matches!(egress, schedule::Egress::Released) {
            state.flow_wakes(read.connection);
            state.requests.wake_egress();
            if read.connection.has_event() || read.connection.is_blocked() {
                state.pump::<_, _, _, _, _, _, true>(
                    read.connection,
                    owner,
                    &mut bindings,
                    self.limits,
                    work,
                    mode,
                    read.report,
                );
            } else {
                state.pump::<_, _, _, _, _, _, false>(
                    read.connection,
                    owner,
                    &mut bindings,
                    self.limits,
                    work,
                    mode,
                    read.report,
                );
            }
        }
        let mut events = drain::Events::new(work);
        loop {
            let event = match read
                .next(&mut events, &mut state.requests)
                .map_err(app::Error::Connection)?
            {
                ControlFlow::Break(()) => break,
                ControlFlow::Continue(None) => continue,
                ControlFlow::Continue(Some(event)) => event,
            };
            match event {
                Event::Head { message, head } => {
                    let result = self
                        .router
                        .begin(
                            head,
                            state,
                            read.connection,
                            message.key(),
                            message.boundary(),
                            owner,
                            work,
                            self.limits,
                            read.report,
                        )
                        .map_err(app::Error::Connection)?;
                    if let ControlFlow::Break(code) = result {
                        read.connection.streams().cancel(message.key(), code);
                    }
                }
                Event::Data {
                    selected,
                    data,
                    boundary,
                } => {
                    let control = task::raw::Requests::<R, 7>::receive(
                        selected.into_inner(),
                        &mut state.body_credit,
                        read.connection,
                        [data],
                        boundary,
                        owner,
                        &mut bindings,
                        self.limits,
                        mode,
                        read.report,
                    );
                    state.requests.account(control);
                }
                Event::Trailers {
                    selected,
                    head,
                    boundary,
                } => {
                    if matches!(boundary, Boundary::End) {
                        let control = task::raw::Requests::<R, 7>::receive(
                            selected.into_inner(),
                            &mut state.body_credit,
                            read.connection,
                            [],
                            Boundary::End,
                            owner,
                            &mut bindings,
                            self.limits,
                            mode,
                            read.report,
                        );
                        state.requests.account(control);
                    }
                    drop(head);
                }
                Event::Reset { selected } => {
                    let key = selected.key();
                    if let Err(error) = unsafe {
                        task::raw::Requests::<R, 7>::close(
                            selected.into_inner(),
                            &mut state.body_credit,
                            read.connection,
                        )
                    } {
                        read.connection.streams().cancel(key, error.code());
                    }
                }
            }
        }
        let progress = events.finish();
        state.flow_wakes(read.connection);
        state.pump::<_, _, _, _, _, _, true>(
            read.connection,
            owner,
            &mut bindings,
            self.limits,
            work,
            mode,
            read.report,
        );
        if read.connection.is_blocked() && state.requests.has_runnable() {
            state.flow_wakes(read.connection);
            state.pump::<_, _, _, _, _, _, false>(
                read.connection,
                owner,
                &mut bindings,
                self.limits,
                work,
                mode,
                read.report,
            );
        }
        if !read.connection.has_event() {
            state.flow_wakes(read.connection);
            state.pump::<_, _, _, _, _, _, false>(
                read.connection,
                owner,
                &mut bindings,
                self.limits,
                work,
                mode,
                read.report,
            );
        }
        if read.connection.has_event() || state.requests.has_runnable() {
            read.turn.wake().wake();
        }
        Ok(progress)
    }

    fn activity(state: &Self::State) -> schedule::Quiescence {
        if state.requests.is_empty() {
            schedule::Quiescence::Quiet
        } else {
            schedule::Quiescence::Busy
        }
    }
}

impl<'d, R: task::raw::SyncCases<'d>> app::Service<'d, ()> for Route<R> {
    fn close<E: event::Evidence, O: Copy>(
        &mut self,
        state: &mut Self::State,
        carrier: &mut machine::Connection<
            'd, ServerRole, Self::Fields, Shared<resident::State<'d>>, rules::RejectPush, E,
        >,
        _: O,
    ) {
        if !state.requests.is_empty() {
            for index in 0..state.requests.capacity() {
                let Some(key) = state.requests.key_at(index) else {
                    continue;
                };
                if let Some(entry) = state.requests.entry(key) {
                    if let Err(error) = unsafe {
                        task::raw::Requests::<R, 7>::close(
                            entry.into_inner(),
                            &mut state.body_credit,
                            carrier,
                        )
                    } {
                        carrier.streams().cancel(key, error.code());
                    }
                }
            }
        }
        state.requests.clear();
    }
}

type Link<'a, 'w, 'd, ID, A> = conn::Ctx<
    'a,
    'w,
    'd,
    ID,
    <A as Application<'w, 'd, ID>>::Wire,
    <A as Application<'w, 'd, ID>>::Egress,
    <A as Application<'w, 'd, ID>>::EgressTag,
    <A as Application<'w, 'd, ID>>::EgressMode,
>;

pub trait Http1<'w, 'd: 'w, ID: Identity>: Application<'w, 'd, ID> {
    type TransportTag;
    fn prefixed(prefix: Prefix) -> Self::Conn;
    fn receive_head<'s>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        head: scoped::Head<'s, 'w, 'd, Self::Wire>,
        driver: &mut driver::Local<'d>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>>;
}

#[pin_project::pin_project]
pub struct Cleartext<H, T> {
    #[pin]
    http: H,
    #[pin]
    h2: T,
}

impl<'d, ID: Identity, A: app::Spec<'d, G>, F, B, G> App<'d, ID, A, wire::Identity, F, B, (), G> {
    pub fn cleartext<'w, H>(
        mut self,
        http: H,
        budget: Budget,
    ) -> Cleartext<H, Self>
    where
        'd: 'w,
        H: Http1<'w, 'd, ID, Egress = B>,
    {
        self.plan.receive = self.plan.receive.max(budget);
        Cleartext { http, h2: self }
    }
}

pub enum Protocol<H, T> {
    Preface(Prefix),
    Http1(H),
    Http2(T),
}

impl<'w, 'd: 'w, ID: Identity, H, A, F, B, I: receive::Mode<wire::Identity>, G>
    Application<'w, 'd, ID> for Cleartext<H, App<'d, ID, A, wire::Identity, F, B, (), G>>
where
    H: Http1<'w, 'd, ID, Wire = wire::Identity, Input = I, TransportTag = (), EgressTag = ()>,
    A: app::Spec<'d, G>,
    B: data::raw::Payload<'d>,
    App<'d, ID, A, wire::Identity, F, B, (), G>: Application<
            'w,
            'd,
            ID,
            Wire = wire::Identity,
            Input = receive::Scoped<true>,
            Conn = State<'d, ID, A, (), G>,
            Build = runtime::Build<A::Build>,
            Egress = H::Egress,
            EgressTag = (),
            EgressMode = H::EgressMode,
        >,
{
    type Conn = Protocol<H::Conn, State<'d, ID, A, (), G>>;
    type Build = Infallible;
    type Wire = wire::Identity;
    type WireFailure = failures::Close;
    type Egress = H::Egress;
    type EgressTag = ();
    type EgressMode = H::EgressMode;
    type Input = receive::Scoped<true>;
    const NOTIFY: bool = true;

    fn connection(self: pin::Pin<&Self>, _: &random::Seed) -> Result<Self::Conn, Infallible> {
        Ok(Protocol::Preface(Prefix::default()))
    }
    fn build_failed(self: pin::Pin<&mut Self>, error: Infallible) {
        match error {}
    }
    fn timing(&self) -> handler::Timing {
        handler::Timing::Managed
    }
    fn deadline(self: pin::Pin<&Self>, _: clock::Clock<'_, 'd>) -> Option<clock::Deadline<'d>> {
        None
    }
    fn is_blocked(
        self: pin::Pin<&Self>,
        state: &Self::Conn,
        conn: conn::Ref<'_, 'w, 'd, ID, wire::Identity>,
        pending: egress::Pending,
    ) -> bool {
        match state {
            Protocol::Http1(state) => {
                I::APPLICATION_GATED && self.project_ref().http.is_blocked(state, conn, pending)
            }
            Protocol::Http2(state) => self.project_ref().h2.is_blocked(state, conn, pending),
            Protocol::Preface(_) => false,
        }
    }
    fn close_gate(
        self: pin::Pin<&Self>,
        state: &Self::Conn,
        conn: conn::Ref<'_, 'w, 'd, ID, wire::Identity>,
    ) -> CloseGate {
        match state {
            Protocol::Http1(state) => self.project_ref().http.close_gate(state, conn),
            Protocol::Http2(state) => self.project_ref().h2.close_gate(state, conn),
            Protocol::Preface(_) => CloseGate::Immediate,
        }
    }
    fn timeout(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        match state {
            Protocol::Http1(state) => self.project().http.timeout(state, conn, driver),
            Protocol::Http2(state) => self.project().h2.timeout(state, conn, driver),
            Protocol::Preface(_) => handler::Timeout::Discard,
        }
    }
    fn drain(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Drain {
        match state {
            Protocol::Http1(state) => self.project().http.drain(state, conn, driver),
            Protocol::Http2(state) => self.project().h2.drain(state, conn, driver),
            Protocol::Preface(_) => handler::Drain::Discard,
        }
    }
    fn activate(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) {
        match state {
            Protocol::Http1(state) => self.project().http.activate(state, conn, driver),
            Protocol::Http2(state) => self.project().h2.activate(state, conn, driver),
            Protocol::Preface(_) => {}
        }
    }
    fn eof(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        end: receive::End,
        driver: &mut driver::Local<'d>,
    ) {
        if let Protocol::Http1(state) = state {
            self.project().http.eof(state, conn, end, driver);
        }
    }
    fn discarded(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) {
        if let Protocol::Http1(state) = state {
            self.project().http.discarded(state, conn, driver);
        }
    }
    fn close(self: pin::Pin<&mut Self>, state: &mut Self::Conn, id: conn::Id<'d, ID>) {
        match state {
            Protocol::Http1(state) => self.project().http.close(state, id),
            Protocol::Http2(state) => self.project().h2.close(state, id),
            Protocol::Preface(_) => {}
        }
    }

    fn send(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) {
        match state {
            Protocol::Http1(state) => self.project().http.send(state, conn, driver),
            Protocol::Http2(state) => self.project().h2.send(state, conn, driver),
            Protocol::Preface(_) => {}
        }
    }

    fn retention(&self) -> Budget {
        self.h2.retention()
    }

    fn receive<'s, R: bytes::TryRetain>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'_, 'w, 'd, ID, Self>,
        input: scoped::Input<'s, 'w, 'd, wire::Identity>,
        driver: &mut driver::Local<'d>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        let this = self.project();
        match state {
            Protocol::Http2(state) => this.h2.receive::<R>(state, conn, input, driver),
            Protocol::Http1(state) => {
                let Some(head) = input.head() else {
                    return Ok(receive::Outcome::Continue);
                };
                this.http.receive_head(state, conn, head, driver)
            }
            Protocol::Preface(prefix) => {
                let Some(head) = input.head() else {
                    return Ok(receive::Outcome::Continue);
                };
                let partial = !prefix.as_ref().is_empty();
                match take(prefix).read(head.input().as_ref()) {
                    Ok((_, preface::Read::Pending(matched))) => {
                        *prefix = matched;
                        if !partial
                            && let Err(cause) =
                                conn.try_ensure_deadline(driver.driver_ref().clock().now())
                        {
                            conn.reject_deadline(cause);
                            return Ok(receive::Outcome::CloseAfter);
                        }
                        match head.finish() {
                            Ok(rest) => {
                                rest.settle()?;
                                Ok(receive::Outcome::Continue)
                            }
                            Err(cause) => {
                                Ok(receive::Outcome::Failed(receive::Failure::Input(cause)))
                            }
                        }
                    }
                    Ok((count, preface::Read::Complete(_))) => {
                        let mut selected = match State::try_new(
                            &this.h2.app,
                            &this.h2.plan.protocol,
                            hash::Seed::new(driver.driver_ref().random_seed()),
                            PrefacePhase::InitialSettings,
                        ) {
                            Ok(selected) => selected,
                            Err(cause) => {
                                this.h2.build_failed(cause);
                                return Ok(receive::Outcome::CloseAfter);
                            }
                        };
                        if partial {
                            conn.cancel_deadline();
                        }
                        let result = match head.consume_max(count) {
                            Ok(rest) => this.h2.receive::<R>(&mut selected, conn, rest, driver),
                            Err(cause) => {
                                Ok(receive::Outcome::Failed(receive::Failure::Input(cause)))
                            }
                        };
                        *state = Protocol::Http2(selected);
                        result
                    }
                    Err(mismatch) => {
                        let mut selected = H::prefixed(mismatch.into_parts().0);
                        let result = this.http.receive_head(&mut selected, conn, head, driver);
                        *state = Protocol::Http1(selected);
                        result
                    }
                }
            }
        }
    }
}
