//! Static host for protocol-independent server applications.

use core::{convert::Infallible, ops::ControlFlow};
use std::{
    fmt, iter, marker,
    mem::{replace, take},
    pin,
};

use crate::{
    ServerRole,
    conn::{
        Error, config,
        ingress::PrefacePhase,
        machine::{self, ops},
        outputs::transfer,
        preface,
    },
    frame::numbers,
    server::{
        self,
        app::{self, Fault, Spec},
        runtime::{
            self, input,
            output::{self, End},
        },
        state::{Projection, try_sync},
        task::{Transport, response::Deadline, timers},
    },
    stream,
};
use dope::core::{
    driver,
    driver::{
        Seed,
        route::Identity,
        schedule::{app::Work, clock, ready},
    },
};
use dope::manifold::app::receive::{self, limits::Budget};
use dope::manifold::network::{
    conn::{
        egress::{self, exec},
        slot::types::CloseGate,
    },
    listener::{
        conn::{self, Ctx, Id, Ref},
        handler,
    },
    wire::{self, open, receive::scoped, terminal},
};
use dope::net::link::egress::data;
use handler::{Application, failures};
use o3::{
    buffer::{bytes, resident, segments, storage::Shared},
    mem::{self, slot},
};
use sark_core::{
    life::{self, exchange, mode, owners},
    manifold::{schedule, server::drain},
};
use sark_http::{
    field::metadata::section::rules, owner::Effect, payload::compress::dynamic::hash,
    preface::Prefix,
};

mod state;
pub use state::State;

type Carrier<'d, ID, A> = machine::Connection<
    'd,
    ServerRole,
    <A as Spec<'d, ID>>::Fields,
    Shared<resident::State<'d>>,
    rules::RejectPush,
    <A as Spec<'d, ID>>::Evidence,
>;

type Context<'a, 'w, 'd, ID, A, W, B, M> = Ctx<
    'a,
    'w,
    'd,
    ID,
    W,
    B,
    <M as Transport<'d, ID>>::Tag,
    exec::Guaranteed<<A as Spec<'d, ID>>::Egress>,
>;

#[pin_project::pin_project]
pub struct App<'d, ID: Identity + 'd, A: Spec<'d, ID>, W, P, M, D: timers::Policy<'d>> {
    #[pin]
    pub(in crate::server) app: A,
    pub(in crate::server) plan: server::Plan<Budget, A::Config, config::Validated<ServerRole>>,
    pub(in crate::server) execution: A::Work,
    pub(in crate::server) mode: M,
    pub(in crate::server) deadlines: D,
    pub(in crate::server) fault: P,
    wire: marker::PhantomData<fn() -> (W, ID, &'d ())>,
}

impl<'d, ID: Identity + 'd, A: Spec<'d, ID>, W, P, M, D: timers::Policy<'d>>
    App<'d, ID, A, W, P, M, D>
{
    pub fn new(
        app: A,
        plan: server::Plan<Budget, A::Config, config::Validated<ServerRole>>,
        mode: M,
        timer: D,
        fault: P,
    ) -> Self {
        Self {
            app,
            plan,
            execution: A::Work::default(),
            mode,
            deadlines: timer,
            fault,
            wire: marker::PhantomData,
        }
    }
}

impl<'d, ID: Identity + 'd, A: Spec<'d, ID>, W, P, M> App<'d, ID, A, W, P, M, timers::Disabled> {
    pub fn with_timer<D: timers::Policy<'d>>(self, timer: D) -> App<'d, ID, A, W, P, M, D> {
        App {
            app: self.app,
            plan: self.plan,
            execution: self.execution,
            mode: self.mode,
            deadlines: timer,
            fault: self.fault,
            wire: self.wire,
        }
    }
}

impl<'d, ID, A, W, P> App<'d, ID, A, W, P, mode::Disabled, timers::Disabled>
where
    ID: Identity + 'd,
    A: Spec<'d, ID, Config = ()>,
{
    pub fn plain(app: A, plan: server::Plan, fault: P) -> Result<Self, config::Error> {
        let layout = app.layout(&());
        let minimum = plan.resident_len();
        let machine = plan.build_for(layout.streams())?;
        let protocol = config::Validated::new(machine)?;
        let per = crate::INGRESS_RETENTION
            .try_limit(layout.bytes())
            .map_err(config::Error::IngressBudgetOverflow)?;
        Ok(Self::new(
            app,
            server::Plan {
                config: (),
                receive: Budget::new(per, minimum),
                protocol,
            },
            mode::Disabled,
            timers::Disabled,
            fault,
        ))
    }
}

impl<'d, ID, A, W, P> App<'d, ID, A, W, P, mode::Disabled, timers::Disabled>
where
    ID: Identity + 'd,
    A: Spec<'d, ID, Config = server::Config>,
{
    pub fn try_sync(app: A, plan: server::Plan, fault: P) -> Result<Self, config::Error> {
        let protocol = config::Validated::new(plan.build()?)?;
        let minimum = plan.resident_len();
        let config = plan.config();
        let layout = app.layout(&config);
        let per = crate::INGRESS_RETENTION
            .try_limit(layout.bytes())
            .map_err(config::Error::IngressBudgetOverflow)?;
        Ok(Self::new(
            app,
            server::Plan {
                config,
                receive: Budget::new(per, minimum),
                protocol,
            },
            mode::Disabled,
            timers::Disabled,
            fault,
        ))
    }
}

impl<'d, ID, A, W, P, M, D> App<'d, ID, A, W, P, M, D>
where
    ID: Identity + 'd,
    A: Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d>,
{
    fn flush<'w, B>(
        app: &A::State,
        native: &mut Carrier<'d, ID, A>,
        conn: &mut Context<'_, 'w, 'd, ID, A, W, B, M>,
        driver: &mut driver::Local<'d>,
        error: Option<numbers::ErrorCode>,
        mode: &mut M,
        fault: &mut P,
    ) -> output::Progress
    where
        'd: 'w,
        B: data::raw::Payload<'d>,
        segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<B>,
    {
        let end = match error {
            Some(code) => {
                native.control().goaway(code);
                End::Close
            }
            None => State::<'d, ID, A, D>::settle(app, native),
        };
        match transfer::finish(native, conn, driver, end, mode) {
            Ok(progress) => progress,
            Err((cause, progress)) => {
                if A::FAULT {
                    app::report(fault, conn.id(), &cause);
                } else {
                    mode.diagnostic(&cause);
                }
                progress
            }
        }
    }

    fn fail<'w, B>(
        self: pin::Pin<&mut Self>,
        state: &mut State<'d, ID, A, D>,
        conn: &mut Context<'_, 'w, 'd, ID, A, W, B, M>,
        driver: &mut driver::Local<'d>,
        error: app::Error<A::Failure>,
    ) where
        'd: 'w,
        B: data::raw::Payload<'d>,
        segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<B>,
    {
        let this = self.project();
        let code = match error {
            app::Error::Connection(cause) if !A::FAULT => {
                this.mode.diagnostic(&cause);
                cause.code()
            }
            cause => this.fault.failed(conn.id(), cause),
        };
        Self::flush(
            &state.app,
            &mut state.carrier,
            conn,
            driver,
            Some(code),
            this.mode,
            this.fault,
        );
    }

    fn ingress<'s, 'w, Q>(
        mut selected: pin::Pin<&mut A>,
        app: &mut A::State,
        native: &mut Carrier<'d, ID, A>,
        exec: &mut A::Work,
        config: &A::Config,
        work: Work<'_, 'd>,
        id: Id<'d, ID>,
        wake: ready::Target<'d>,
        driver: &mut driver::Local<'d>,
        mode: &mut Q,
        report: &mut P,
        mut egress: schedule::Egress,
        mut source: Option<&mut input::Turn<'s, 'w, 'd, W>>,
    ) -> Result<drain::Progress, app::Error<A::Failure>>
    where
        'd: 'w,
        Q: life::Mode<Id<'d, ID>, stream::Key, Observer: timers::Transitions>,
    {
        let mut total = drain::Progress::default();
        if native.status().lifecycle().is_closing() {
            if let Some(source) = source {
                source.discard();
            }
            return Ok(total);
        }
        let has_data = source.is_some();
        if let Some(source) = source.as_deref_mut()
            && let Err(cause) = native.ingress().try_bind(source.budget)
        {
            source.discard();
            return Err(cause.into());
        }
        for mut input in iter::once(None).chain(source.map(Some)) {
            if input.is_none() {
                if has_data && !native.has_event() && !native.is_blocked() {
                    continue;
                }
                let progress = selected.as_mut().drive::<_, _, false>(
                    app,
                    native,
                    exec,
                    config,
                    work,
                    id,
                    wake,
                    driver,
                    mode,
                    report,
                    replace(&mut egress, schedule::Egress::Unchanged),
                )?;
                total.merge(progress);
                if total.is_exhausted() {
                    return Ok(total);
                }
                if !native.is_blocked() {
                    continue;
                }
            }
            loop {
                let parsed = match input.as_deref_mut() {
                    Some(source) => match source.borrow(native) {
                        ControlFlow::Continue(parsed) => parsed,
                        ControlFlow::Break(()) => return Ok(total),
                    },
                    None => native.ingress().resume(),
                };
                let pressure = match parsed {
                    Ok(()) => {
                        let progress = selected.as_mut().drive::<_, _, false>(
                            app,
                            native,
                            exec,
                            config,
                            work,
                            id,
                            wake,
                            driver,
                            mode,
                            report,
                            replace(&mut egress, schedule::Egress::Unchanged),
                        )?;
                        total.merge(progress);
                        break;
                    }
                    Err(cause) if cause.is_pressure() => cause,
                    Err(cause) => return Err(cause.into()),
                };
                let drained = selected.as_mut().drive::<_, _, true>(
                    app,
                    native,
                    exec,
                    config,
                    work,
                    id,
                    wake,
                    driver,
                    mode,
                    report,
                    replace(&mut egress, schedule::Egress::Unchanged),
                )?;
                total.merge(drained);
                if drained.is_exhausted() && native.is_blocked() {
                    return Ok(total);
                }
                if drained.is_exhausted() || !drained.has_drained() {
                    return Err(pressure.into());
                }
            }
            if total.is_exhausted() {
                break;
            }
        }
        Ok(total)
    }

    fn turn<'s, 'w, const TIMEOUT: bool, B>(
        mut self: pin::Pin<&mut Self>,
        state: &mut State<'d, ID, A, D>,
        conn: &mut Context<'_, 'w, 'd, ID, A, W, B, M>,
        driver: &mut driver::Local<'d>,
        mut source: Option<&mut input::Turn<'s, 'w, 'd, W>>,
        mut egress: schedule::Egress,
    ) -> handler::Timeout<'d>
    where
        'd: 'w,
        B: data::raw::Payload<'d>,
        segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<B>,
    {
        if TIMEOUT && !D::ENABLED && !A::TIMING {
            return handler::Timeout::Discard;
        }
        let id = conn.id();
        let wake = conn.control().wake_target();
        let work = conn.work();
        let now = driver.driver_ref().clock().now();
        let mut this = self.as_mut().project();
        let native = &mut state.carrier;
        let app = &mut state.app;
        let cfg = &this.plan.config;
        let mut view = Projection::new(this.mode, &mut state.deadlines, now, this.deadlines);
        let expiry = this
            .app
            .as_mut()
            .expire(app, native, id, &mut view, &mut egress);
        let mut result = if matches!(expiry, Deadline::Ready) {
            Self::ingress(
                this.app.as_mut(),
                app,
                native,
                this.execution,
                cfg,
                work,
                id,
                wake,
                driver,
                &mut view,
                this.fault,
                egress,
                source.as_deref_mut(),
            )
        } else {
            Ok(drain::Progress::default())
        };
        if source.as_deref().is_some_and(input::Turn::is_failed) {
            return handler::Timeout::Discard;
        }
        if let Err(error) = &result
            && let Some(source) = source.as_deref_mut()
            && (!error.connection().is_some_and(Error::is_pressure) || !native.is_blocked())
        {
            source.discard();
        }
        let local = this.app.as_ref().has_work(app, native, cfg);
        if let Err(error) = &result
            && error.connection().is_some_and(Error::is_pressure)
            && native.is_blocked()
            && ((source.is_some() && (native.queued() != 0 || local))
                || (!conn.control().is_closing()
                    && (native.queued() != 0
                        || matches!(conn.pending(), egress::Pending::Present))))
        {
            result = Ok(drain::Progress::default());
        }
        if local
            || result
                .as_ref()
                .is_ok_and(|progress| progress.is_exhausted())
        {
            wake.wake();
        }
        if A::ARM_AFTER_FLUSH && result.is_ok() && matches!(expiry, Deadline::Ready) {
            loop {
                let posted = Self::flush(app, native, conn, driver, None, view.mode, this.fault);
                if matches!(posted, output::Progress::Blocked) {
                    break;
                }
                if native.status().lifecycle().is_closing() {
                    continue;
                }
                match Self::ingress(
                    this.app.as_mut(),
                    app,
                    native,
                    this.execution,
                    cfg,
                    work,
                    id,
                    wake,
                    driver,
                    &mut view,
                    this.fault,
                    schedule::Egress::Released,
                    None,
                ) {
                    Ok(progress) => {
                        if progress.is_exhausted() {
                            wake.wake();
                        }
                    }
                    Err(error)
                        if error.connection().is_some_and(Error::is_pressure)
                            && native.is_blocked()
                            && !conn.control().is_closing()
                            && (native.queued() != 0
                                || matches!(conn.pending(), egress::Pending::Present)) => {}
                    Err(error) => {
                        result = Err(error);
                        break;
                    }
                }
            }
        }
        if matches!(expiry, Deadline::Ready) {
            view.observe_head(native);
        }
        let (change, alarm) = view.finish();
        let error = if let Some(cause) = alarm {
            Some(app::Error::Connection(Error::Deadline(cause)))
        } else if matches!(expiry, Deadline::Critical) {
            Some(app::Error::Connection(Error::CriticalDeadline))
        } else {
            result.err()
        };
        if let Some(error) = error {
            if let Some(source) = source {
                source.discard();
            }
            self.fail(state, conn, driver, error);
            return handler::Timeout::CloseAfter;
        }
        let closing = native.status().lifecycle().is_closing();
        let due = if TIMEOUT
            || ((!A::ARM_AFTER_FLUSH || !closing)
                && (A::TIMING || matches!(change, timers::Change::Changed)))
        {
            let deadline = this
                .deadlines
                .controller(&mut state.deadlines)
                .and_then(|timer| timer.deadline())
                .into_iter()
                .chain(this.app.as_ref().get_ref().deadline(app))
                .min();
            if !TIMEOUT && let Err(cause) = try_sync(deadline, conn) {
                conn.reject(conn::Failure::Deadline(cause));
                Self::flush(
                    app,
                    native,
                    conn,
                    driver,
                    Some(numbers::ErrorCode::InternalError),
                    this.mode,
                    this.fault,
                );
                if !A::ARM_AFTER_FLUSH
                    && let Some(source) = source
                {
                    source.discard();
                }
                return handler::Timeout::CloseAfter;
            }
            deadline
        } else {
            None
        };
        if matches!(expiry, Deadline::Expired | Deadline::Wake) {
            wake.wake();
        }
        if !A::ARM_AFTER_FLUSH && (native.queued() != 0 || native.status().lifecycle().is_goaway())
        {
            Self::flush(app, native, conn, driver, None, this.mode, this.fault);
        }
        if TIMEOUT && !(A::ARM_AFTER_FLUSH && native.status().lifecycle().is_closing()) {
            handler::Timeout::Continue(due.map_or(handler::Deadline::Clear, handler::Deadline::Arm))
        } else {
            handler::Timeout::Discard
        }
    }
}

impl<'w, 'd: 'w, ID, A, W, P, M, D> handler::Application<'w, 'd, ID> for App<'d, ID, A, W, P, M, D>
where
    ID: Identity + 'd,
    A: Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d>,
{
    type Conn = State<'d, ID, A, D>;
    type Build = runtime::Build<A::Build>;
    type Wire = W;
    type WireFailure = Self;
    type Egress = segments::raw::Data<'d, (), Infallible>;
    type EgressTag = M::Tag;
    type EgressMode = exec::Guaranteed<A::Egress>;
    type Input = receive::Scoped<true>;
    const NOTIFY: bool = true;
    const TIMING: handler::Timing = if D::ENABLED || A::TIMING {
        handler::Timing::Managed
    } else {
        handler::Timing::Disabled
    };

    fn connection(self: pin::Pin<&Self>, seed: &Seed) -> Result<Self::Conn, Self::Build> {
        let this = self.get_ref();
        State::try_new(
            &this.app,
            &this.plan,
            &this.deadlines,
            hash::Seed::new(seed),
            PrefacePhase::Magic,
        )
    }

    fn build_failed(self: pin::Pin<&mut Self>, cause: Self::Build) {
        let this = self.project();
        if A::FAULT {
            this.fault.construction(cause);
        } else {
            match cause {
                runtime::Build::App(cause) => this.mode.diagnostic(&cause),
                runtime::Build::Connection(cause) => {
                    this.mode
                        .diagnostic(&runtime::Build::<Infallible>::Connection(cause))
                }
                runtime::Build::Deadlines(cause) => {
                    this.mode
                        .diagnostic(&runtime::Build::<Infallible>::Deadlines(cause))
                }
            }
        }
    }

    fn accept<'e>(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        conn: Link<'e, 'w, 'd, ID, Self>,
    ) -> receive::Outcome {
        let this = self.project();
        this.app.as_ref().accept(conn.id(), this.mode)
    }

    fn is_blocked(
        self: pin::Pin<&Self>,
        state: &Self::Conn,
        _: Ref<'_, 'w, 'd, ID, W>,
        pending: egress::Pending,
    ) -> bool {
        state.carrier.is_blocked()
            && (state.carrier.queued() != 0 || matches!(pending, egress::Pending::Present))
    }

    fn close_gate(
        self: pin::Pin<&Self>,
        state: &Self::Conn,
        conn: Ref<'_, 'w, 'd, ID, W>,
    ) -> CloseGate {
        if state.carrier.queued() == 0 || conn.is_terminal() {
            CloseGate::Immediate
        } else {
            CloseGate::Deferred
        }
    }

    fn deadline(self: pin::Pin<&Self>, _: clock::Clock<'_, 'd>) -> Option<clock::Deadline<'d>> {
        None
    }

    fn timeout<'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'e, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        self.turn::<true, _>(state, &mut conn, driver, None, schedule::Egress::Unchanged)
    }

    fn drain<'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'e, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Drain {
        let activity = State::<'d, ID, A, D>::activity(&state.app, &state.carrier);
        let drain = state.carrier.control().drain(activity);
        let complete = matches!(drain, ops::Drain::Complete)
            || state.carrier.status().lifecycle().is_closing();
        let this = self.project();
        if state.carrier.queued() != 0 || complete {
            Self::flush(
                &state.app,
                &mut state.carrier,
                &mut conn,
                driver,
                None,
                this.mode,
                this.fault,
            );
        }
        if complete {
            handler::Drain::Complete
        } else {
            handler::Drain::Pending
        }
    }

    fn activate<'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'e, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) {
        self.turn::<false, _>(state, &mut conn, driver, None, schedule::Egress::Unchanged);
    }

    fn receive<'s, 'e, I: bytes::TryRetain>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'e, 'w, 'd, ID, Self>,
        chunk: scoped::Input<'s, 'w, 'd, W>,
        driver: &mut driver::Local<'d>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        let mut source = input::Turn::new(chunk);
        self.turn::<false, _>(
            state,
            &mut conn,
            driver,
            Some(&mut source),
            schedule::Egress::Unchanged,
        );
        source.settle()
    }

    fn send<'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'e, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) {
        self.turn::<false, _>(state, &mut conn, driver, None, schedule::Egress::Released);
    }

    fn released(
        self: pin::Pin<&mut Self>,
        id: Id<'d, ID>,
        egress: slot::Occupied<'_, Self::Egress>,
        tag: Self::EgressTag,
        cause: handler::Disposition,
    ) {
        if let Some(effect) = M::release(egress, tag, cause) {
            owners::Projection::new(self.project().mode).apply(Effect::new(
                exchange::Id::new(id, *effect.key()),
                effect.charge(),
                effect.change(),
            ));
        }
    }

    fn close(self: pin::Pin<&mut Self>, state: &mut Self::Conn, id: Id<'d, ID>) {
        let this = self.project();
        this.app
            .closing(&mut state.app, &mut state.carrier, id, this.mode);
    }

    fn retired(self: pin::Pin<&mut Self>, state: &mut Self::Conn, conn: conn::Retired<'_, 'd, ID>) {
        let this = self.project();
        this.app
            .as_ref()
            .retired(&state.app, &state.carrier, conn.id(), this.mode);
    }

    fn retention(&self) -> Budget {
        self.plan.receive
    }
}

impl<'w, 'd: 'w, ID, A, W, P, M, D> failures::Policy<'w, 'd, Self, ID>
    for App<'d, ID, A, W, P, M, D>
where
    ID: Identity + 'd,
    A: Spec<'d, ID>,
    W: wire::Spec + 'd,
    D: timers::Policy<'d>,
    Self: handler::Application<'w, 'd, ID, Wire = W>,
    P: Fault<'d, W, A::Failure, ID, <Self as handler::Application<'w, 'd, ID>>::Build>,
{
    fn open_failed(app: pin::Pin<&mut Self>, cause: open::Error<'w, W>) {
        app.project().fault.open(cause);
    }

    fn wire_failed<'e>(
        app: pin::Pin<&mut Self>,
        _: &mut <Self as handler::Application<'w, 'd, ID>>::Conn,
        conn: Link<'e, 'w, 'd, ID, Self>,
        cause: terminal::Error<'w, W>,
    ) {
        app.project().fault.wire(conn.id(), cause);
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

impl<'d, ID: Identity + 'd, A: Spec<'d, ID>, P>
    App<'d, ID, A, wire::Identity, P, mode::Disabled, timers::Disabled>
{
    pub fn cleartext<'w, H>(mut self, http: H, budget: Budget) -> Cleartext<H, Self>
    where
        'd: 'w,
        H: Http1<'w, 'd, ID>,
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

impl<'w, 'd: 'w, ID, H, A, P, I> Application<'w, 'd, ID>
    for Cleartext<H, App<'d, ID, A, wire::Identity, P, mode::Disabled, timers::Disabled>>
where
    ID: Identity + 'd,
    I: receive::Mode<wire::Identity>,
    H: Http1<
            'w,
            'd,
            ID,
            Wire = wire::Identity,
            Input = I,
            TransportTag = [u8; 0],
            EgressTag = [u8; 0],
            EgressMode = exec::Guaranteed<A::Egress>,
        >,
    A: Spec<'d, ID>,
    A::Build: fmt::Debug,
    P: Fault<'d, wire::Identity, A::Failure, ID, runtime::Build<A::Build>>,
    segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<H::Egress>,
{
    type Conn = Protocol<H::Conn, State<'d, ID, A, timers::Disabled>>;
    type Build = Infallible;
    type Wire = wire::Identity;
    type WireFailure = failures::Close;
    type Egress = H::Egress;
    type EgressTag = [u8; 0];
    type EgressMode = H::EgressMode;
    type Input = receive::Scoped<true>;
    const NOTIFY: bool = true;
    const TIMING: handler::Timing = handler::Timing::Managed;

    fn connection(self: pin::Pin<&Self>, _: &Seed) -> Result<Self::Conn, Infallible> {
        Ok(Protocol::Preface(Prefix::default()))
    }
    fn build_failed(self: pin::Pin<&mut Self>, error: Infallible) {
        match error {}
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
        mut conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        match state {
            Protocol::Http1(state) => self.project().http.timeout(state, conn, driver),
            Protocol::Http2(state) => self.project().h2.turn::<true, _>(
                state,
                &mut conn,
                driver,
                None,
                schedule::Egress::Unchanged,
            ),
            Protocol::Preface(_) => handler::Timeout::Discard,
        }
    }
    fn drain(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Drain {
        match state {
            Protocol::Http1(state) => self.project().http.drain(state, conn, driver),
            Protocol::Http2(state) => {
                let activity =
                    State::<'d, ID, A, timers::Disabled>::activity(&state.app, &state.carrier);
                let drain = state.carrier.control().drain(activity);
                let complete = matches!(drain, ops::Drain::Complete)
                    || state.carrier.status().lifecycle().is_closing();
                let this = self.project();
                let h2 = this.h2.project();
                if state.carrier.queued() != 0 || complete {
                    App::<'d, ID, A, _, _, _, timers::Disabled>::flush(
                        &state.app,
                        &mut state.carrier,
                        &mut conn,
                        driver,
                        None,
                        h2.mode,
                        h2.fault,
                    );
                }
                if complete {
                    handler::Drain::Complete
                } else {
                    handler::Drain::Pending
                }
            }
            Protocol::Preface(_) => handler::Drain::Discard,
        }
    }
    fn activate(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) {
        match state {
            Protocol::Http1(state) => self.project().http.activate(state, conn, driver),
            Protocol::Http2(state) => {
                self.project().h2.turn::<false, _>(
                    state,
                    &mut conn,
                    driver,
                    None,
                    schedule::Egress::Unchanged,
                );
            }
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
        mut conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) {
        match state {
            Protocol::Http1(state) => self.project().http.send(state, conn, driver),
            Protocol::Http2(state) => {
                self.project().h2.turn::<false, _>(
                    state,
                    &mut conn,
                    driver,
                    None,
                    schedule::Egress::Released,
                );
            }
            Protocol::Preface(_) => {}
        }
    }

    fn retention(&self) -> Budget {
        self.h2.plan.receive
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
            Protocol::Http2(state) => {
                let mut source = input::Turn::new(input);
                this.h2.turn::<false, _>(
                    state,
                    &mut conn,
                    driver,
                    Some(&mut source),
                    schedule::Egress::Unchanged,
                );
                source.settle()
            }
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
                            && let Err(cause) = conn.try_ensure(driver.driver_ref().clock().now())
                        {
                            conn.reject(conn::Failure::Deadline(cause));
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
                            &this.h2.plan,
                            &this.h2.deadlines,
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
                            conn.cancel();
                        }
                        let result = match head.consume_max(count) {
                            Ok(rest) => {
                                let mut source = input::Turn::new(rest);
                                this.h2.turn::<false, _>(
                                    &mut selected,
                                    &mut conn,
                                    driver,
                                    Some(&mut source),
                                    schedule::Egress::Unchanged,
                                );
                                source.settle()
                            }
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
