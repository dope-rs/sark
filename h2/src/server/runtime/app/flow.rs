use std::{convert::Infallible, fmt, pin};

use crate::{
    conn::{Error, outputs::transfer::listener},
    frame::numbers,
    server::{
        app::{self, link},
        lane,
        runtime::{
            self,
            app::{App, Carrier, State},
            input,
            output::{self, End},
        },
        task::{self, Transport, response::Deadline, timers},
    },
    stream::{self, Key},
};
use dope::{
    core::driver::{self, route::Identity, schedule::clock},
    manifold::network::{
        conn::{
            Stated,
            egress::{self, exec},
        },
        listener::{
            conn::{self, deadline},
            handler,
        },
        wire,
    },
    net::link::egress::data,
};
use o3::{buffer::segments, mem};
use sark_core::{
    deadline::control::{self, State as _},
    life::session::report::{Report, Scope},
    manifold::{schedule, server::drain},
};

type Context<'a, 'w, 'd, ID, A, W, B, M> = conn::Ctx<
    'a,
    'w,
    'd,
    conn::Bundle<
        'd,
        ID,
        W,
        B,
        <M as Transport<'d, ID>>::Tag,
        exec::Guaranteed<<A as app::Spec<'d, ID>>::Egress>,
    >,
>;

type Timed<'a, 'd, ID, A, P, M, D> = lane::Bundle<
    'd,
    ID,
    control::Project<'a, 'd, M, <D as timers::Policy<'d>>::State, Key>,
    P,
    <A as app::Spec<'d, ID>>::Fields,
    <A as app::Spec<'d, ID>>::Evidence,
>;

pub(super) fn flush<'d, 'w, ID, A, W, P, M, D, B>(
    app: &A::State,
    native: &mut Carrier<'d, ID, A>,
    conn: &mut Context<'_, 'w, 'd, ID, A, W, B, M>,
    driver: &mut driver::Local<'d>,
    error: Option<(numbers::ErrorCode, Stated)>,
    mode: &mut M,
    fault: &mut P,
) -> output::Progress
where
    ID: Identity + 'd,
    A: app::Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Report<conn::Id<'d, ID>, Key, Error, Sink: link::Wire<'d, W, ID, runtime::Build<A::Build>>>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d>,
    'd: 'w,
    B: data::raw::Payload<'d>,
    segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<B>,
{
    let end = match error {
        Some((code, cause)) => {
            native.goaway(code);
            End::Close(cause)
        }
        None => State::<'d, ID, A, D>::settle(app, native),
    };
    match listener::finish(native.egress(), conn, driver, end, mode) {
        Ok(progress) => progress,
        Err((cause, progress)) => {
            if !A::FAULT {
                mode.diagnostic(&cause);
            } else {
                fault.external(Scope::Connection(conn.id()), &cause);
            }
            progress
        }
    }
}

fn fail<'d, 'w, ID, A, W, P, M, D, B>(
    host: pin::Pin<&mut App<'d, ID, A, W, P, M, D>>,
    state: &mut State<'d, ID, A, D>,
    conn: &mut Context<'_, 'w, 'd, ID, A, W, B, M>,
    driver: &mut driver::Local<'d>,
    error: app::Error<A::Failure>,
) where
    ID: Identity + 'd,
    A: app::Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Report<conn::Id<'d, ID>, Key, Error, Sink: link::Wire<'d, W, ID, runtime::Build<A::Build>>>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d>,
    'd: 'w,
    B: data::raw::Payload<'d>,
    segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<B>,
{
    let this = host.project();
    let close = match error.connection() {
        Some(Error::Deadline(_) | Error::CriticalDeadline) => Stated::Timeout,
        Some(_) => Stated::Protocol,
        None => Stated::Application,
    };
    let code = match error {
        app::Error::Connection(cause) if !A::FAULT => {
            this.mode.diagnostic(&cause);
            cause.code()
        }
        cause => {
            cause.report(this.fault, Scope::Connection(conn.id()));
            numbers::ErrorCode::from(&cause)
        }
    };
    flush::<ID, A, W, P, M, D, B>(
        &state.app,
        &mut state.carrier,
        conn,
        driver,
        Some((code, close)),
        this.mode,
        this.fault,
    );
}

pub(super) fn turn<'s, 'w, 'd, const TIMEOUT: bool, ID, A, W, P, M, D, B>(
    mut host: pin::Pin<&mut App<'d, ID, A, W, P, M, D>>,
    state: &mut State<'d, ID, A, D>,
    conn: &mut Context<'_, 'w, 'd, ID, A, W, B, M>,
    driver: &mut driver::Local<'d>,
    mut source: Option<&mut input::raw::Source<'s, 'w, 'd, W, ID::Path>>,
    mut egress: schedule::Egress,
) -> handler::Timeout<'d>
where
    ID: Identity + 'd,
    A: app::Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Report<conn::Id<'d, ID>, Key, Error, Sink: link::Wire<'d, W, ID, runtime::Build<A::Build>>>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d, State: control::State<'d, Key, Due: Into<A::Due>>>,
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
    let _reserve = driver
        .driver_ref()
        .ready()
        .has_ready()
        .then(|| work.share::<2>());
    let now = driver.driver_ref().clock().now();
    let mut this = host.as_mut().project();
    let native = &mut state.carrier;
    let app = &mut state.app;
    let cfg = &this.plan.config;
    let clock = &*this.clock;
    let mut view = control::Project::new(this.mode, &mut state.deadlines, now);
    let expiry = this
        .app
        .as_mut()
        .expire(app, native, id, &mut view, &mut egress);
    let mut drive = |router: pin::Pin<&mut A>,
                     app: &mut A::State,
                     native: &mut Carrier<'d, ID, A>,
                     source: Option<&mut input::raw::Source<'s, 'w, 'd, W, ID::Path>>,
                     driver: &mut driver::Local<'d>,
                     view: &mut control::Project<'_, 'd, M, D::State, stream::Key>,
                     fault: &mut P,
                     egress| {
        router.drive::<W, Timed<'_, 'd, ID, A, P, M, D>>(
            app,
            input::raw::Ingress::new((native, source)),
            this.execution,
            task::raw::Turn {
                owner: id,
                work,
                now,
                clock,
                wake,
                mode: view,
                report: fault,
                limits: cfg,
            },
            driver,
            egress,
        )
    };
    let mut result = match expiry {
        Deadline::Ready if native.state().lifecycle().is_closing() => {
            if let Some(source) = source.as_deref_mut() {
                source.discard();
            }
            Ok(drain::Progress::default())
        }
        Deadline::Ready => drive(
            this.app.as_mut(),
            app,
            native,
            source.as_deref_mut(),
            driver,
            &mut view,
            this.fault,
            egress,
        ),
        _ => Ok(drain::Progress::default()),
    };
    if source.as_deref().is_some_and(input::raw::Source::is_failed) {
        return handler::Timeout::Discard;
    }
    if let Err(error) = &result
        && let Some(source) = source.as_deref_mut()
        && (!error.connection().is_some_and(Error::is_pressure) || !native.is_blocked())
    {
        source.discard();
    }
    let resume = result
        .as_ref()
        .is_ok_and(|progress| progress.is_exhausted())
        || this.app.as_ref().has_work(app, native, cfg);
    if let Err(error) = &result
        && error.connection().is_some_and(Error::is_pressure)
        && native.is_blocked()
        && ((source.is_some() && (native.protocol().queued() != 0 || resume))
            || (!conn.control().is_closing()
                && (native.protocol().queued() != 0
                    || matches!(conn.pending(), egress::Pending::Present))))
    {
        result = Ok(drain::Progress::default());
    }
    if resume {
        wake.wake();
    }
    if A::ARM_AFTER_FLUSH && result.is_ok() && matches!(expiry, Deadline::Ready) {
        loop {
            let posted = flush::<ID, A, W, P, M, D, B>(
                app, native, conn, driver, None, view.mode, this.fault,
            );
            if matches!(posted, output::Progress::Blocked) {
                break;
            }
            if native.state().lifecycle().is_closing() {
                continue;
            }
            match drive(
                this.app.as_mut(),
                app,
                native,
                None,
                driver,
                &mut view,
                this.fault,
                schedule::Egress::Released,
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
                        && (native.protocol().queued() != 0
                            || matches!(conn.pending(), egress::Pending::Present)) => {}
                Err(error) => {
                    result = Err(error);
                    break;
                }
            }
        }
    }
    if matches!(expiry, Deadline::Ready)
        && let Some((state, now)) = view.state()
        && let Some(timer) = this.deadlines.controller(state)
    {
        let result = timer.observe_head(native, now);
        view.apply(result);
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
        fail(host, state, conn, driver, error);
        return handler::Timeout::CloseAfter;
    }
    let closing = native.state().lifecycle().is_closing();
    let due = if TIMEOUT
        || ((!A::ARM_AFTER_FLUSH || !closing)
            && (A::TIMING || matches!(change, control::Change::Changed)))
    {
        let deadline = state
            .deadlines
            .deadline()
            .into_iter()
            .chain(this.app.as_ref().get_ref().deadline(app))
            .min();
        if !TIMEOUT && let Err(cause) = try_sync(deadline, conn) {
            conn.reject(conn::Failure::Deadline(cause));
            flush::<ID, A, W, P, M, D, B>(
                app,
                native,
                conn,
                driver,
                Some((numbers::ErrorCode::InternalError, Stated::Timeout)),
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
    if !A::ARM_AFTER_FLUSH
        && (native.protocol().queued() != 0 || native.state().lifecycle().is_goaway())
    {
        flush::<ID, A, W, P, M, D, B>(app, native, conn, driver, None, this.mode, this.fault);
    }
    if TIMEOUT && !(A::ARM_AFTER_FLUSH && native.state().lifecycle().is_closing()) {
        handler::Timeout::Continue(due.map_or(handler::Deadline::Clear, handler::Deadline::Arm))
    } else {
        handler::Timeout::Discard
    }
}

fn try_sync<'d>(
    deadline: Option<clock::Deadline<'d>>,
    conn: &mut conn::Ctx<'_, '_, 'd, impl conn::Spec<'d>>,
) -> Result<(), deadline::Error> {
    let Some(deadline) = deadline else {
        conn.cancel();
        return Ok(());
    };
    conn.try_arm(deadline)
}
