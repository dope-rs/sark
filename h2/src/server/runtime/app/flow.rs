use std::{convert::Infallible, fmt, pin};

use crate::{
    conn::{Error, outputs::transfer::listener},
    frame::numbers,
    server::{
        app::{self, Fault},
        runtime::{
            self,
            app::{App, Carrier, Context, State},
            input,
            output::{self, End},
        },
        state::{Projection, try_sync},
        task::{self, Transport, response::Deadline, timers},
    },
};
use dope::{
    core::driver::{self, route::Identity},
    manifold::network::{
        conn::egress,
        listener::{conn, handler},
        wire,
    },
    net::link::egress::data,
};
use o3::{buffer::segments, mem};
use sark_core::manifold::{schedule, server::drain};

pub(super) fn flush<'d, 'w, ID, A, W, P, M, D, B>(
    app: &A::State,
    native: &mut Carrier<'d, ID, A>,
    conn: &mut Context<'_, 'w, 'd, ID, A, W, B, M>,
    driver: &mut driver::Local<'d>,
    error: Option<numbers::ErrorCode>,
    mode: &mut M,
    fault: &mut P,
) -> output::Progress
where
    ID: Identity + 'd,
    A: app::raw::Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d>,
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
    match listener::finish(native, conn, driver, end, mode) {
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

fn fail<'d, 'w, ID, A, W, P, M, D, B>(
    host: pin::Pin<&mut App<'d, ID, A, W, P, M, D>>,
    state: &mut State<'d, ID, A, D>,
    conn: &mut Context<'_, 'w, 'd, ID, A, W, B, M>,
    driver: &mut driver::Local<'d>,
    error: app::Error<A::Failure>,
) where
    ID: Identity + 'd,
    A: app::raw::Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d>,
    'd: 'w,
    B: data::raw::Payload<'d>,
    segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<B>,
{
    let this = host.project();
    let code = match error {
        app::Error::Connection(cause) if !A::FAULT => {
            this.mode.diagnostic(&cause);
            cause.code()
        }
        cause => this.fault.failed(conn.id(), cause),
    };
    flush::<ID, A, W, P, M, D, B>(
        &state.app,
        &mut state.carrier,
        conn,
        driver,
        Some(code),
        this.mode,
        this.fault,
    );
}

pub(super) fn turn<'s, 'w, 'd, const TIMEOUT: bool, ID, A, W, P, M, D, B>(
    mut host: pin::Pin<&mut App<'d, ID, A, W, P, M, D>>,
    state: &mut State<'d, ID, A, D>,
    conn: &mut Context<'_, 'w, 'd, ID, A, W, B, M>,
    driver: &mut driver::Local<'d>,
    mut source: Option<&mut input::raw::Source<'s, 'w, 'd, W>>,
    mut egress: schedule::Egress,
) -> handler::Timeout<'d>
where
    ID: Identity + 'd,
    A: app::raw::Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d>,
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
    let mut this = host.as_mut().project();
    let native = &mut state.carrier;
    let app = &mut state.app;
    let cfg = &this.plan.config;
    let mut view = Projection::new(this.mode, &mut state.deadlines, now, this.deadlines);
    let expiry = this
        .app
        .as_mut()
        .expire(app, native, id, &mut view, &mut egress);
    let mut drive = |router: pin::Pin<&mut A>,
                     app: &mut A::State,
                     native: &mut Carrier<'d, ID, A>,
                     source: Option<&mut input::raw::Source<'s, 'w, 'd, W>>,
                     driver: &mut driver::Local<'d>,
                     view: &mut Projection<'_, 'd, M, D>,
                     fault: &mut P,
                     egress| {
        let _reserve = work.share::<2>();
        // SAFETY: both calls drive this connection with its bound input or no input.
        unsafe {
            router.drive::<W, _, _>(
                app,
                (native, source),
                this.execution,
                task::raw::Turn {
                    owner: id,
                    work,
                    wake,
                    mode: view,
                    report: fault,
                    limits: cfg,
                },
                driver,
                egress,
            )
        }
    };
    let mut result = if matches!(expiry, Deadline::Ready) {
        'drive: {
            if native.status().lifecycle().is_closing() {
                if let Some(source) = source.as_deref_mut() {
                    source.discard();
                }
                break 'drive Ok(drain::Progress::default());
            }
            if let Some(source) = source.as_deref_mut()
                && let Err(cause) = native.ingress().try_bind(source.budget)
            {
                source.discard();
                break 'drive Err(cause.into());
            }
            drive(
                this.app.as_mut(),
                app,
                native,
                source.as_deref_mut(),
                driver,
                &mut view,
                this.fault,
                egress,
            )
        }
    } else {
        Ok(drain::Progress::default())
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
    let local = this.app.as_ref().has_work(app, native, cfg);
    if let Err(error) = &result
        && error.connection().is_some_and(Error::is_pressure)
        && native.is_blocked()
        && ((source.is_some() && (native.queued() != 0 || local))
            || (!conn.control().is_closing()
                && (native.queued() != 0 || matches!(conn.pending(), egress::Pending::Present))))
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
            let posted = flush::<ID, A, W, P, M, D, B>(
                app, native, conn, driver, None, view.mode, this.fault,
            );
            if matches!(posted, output::Progress::Blocked) {
                break;
            }
            if native.status().lifecycle().is_closing() {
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
        fail(host, state, conn, driver, error);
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
            flush::<ID, A, W, P, M, D, B>(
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
    if !A::ARM_AFTER_FLUSH && (native.queued() != 0 || native.status().lifecycle().is_goaway()) {
        flush::<ID, A, W, P, M, D, B>(app, native, conn, driver, None, this.mode, this.fault);
    }
    if TIMEOUT && !(A::ARM_AFTER_FLUSH && native.status().lifecycle().is_closing()) {
        handler::Timeout::Continue(due.map_or(handler::Deadline::Clear, handler::Deadline::Arm))
    } else {
        handler::Timeout::Discard
    }
}
