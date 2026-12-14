use std::{fmt, pin};

use crate::{
    Key,
    conn::{
        Error,
        machine::ops,
        outputs::{self, transfer::listener},
    },
    frame::numbers,
    server::{
        app::{self, link},
        lane,
        runtime::{
            self,
            app::{App, State},
            input,
            output::End,
        },
        task::{Transport, response::Deadline, run, timers},
    },
};
use dope::manifold::app::receive;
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
        wire::{self, receive::scoped},
    },
    net::link::egress::data,
};
use sark_core::{
    life::session::report::{Report, Scope},
    manifold::{
        deadline::{
            Scheduled,
            control::{self, State as _},
        },
        schedule,
        server::drain,
    },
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
    control::Project<'a, 'd, M, <D as control::Policy<'d, Key, timers::Critical<'d>>>::State, Key>,
    P,
    <A as app::Spec<'d, ID>>::Fields,
    <A as app::Spec<'d, ID>>::Evidence,
>;

pub(super) fn ingress<'s, 'w, 'd, ID, A, W, P, M, D, B>(
    host: pin::Pin<&mut App<'d, ID, A, W, P, M, D>>,
    state: &mut State<'d, ID, A, D>,
    conn: &mut Context<'_, 'w, 'd, ID, A, W, B, M>,
    head: Option<scoped::Head<'s, 'w, 'd, W, ID::Path>>,
    consumed: usize,
    driver: &mut driver::Local<'d>,
) -> Result<receive::Outcome, scoped::Pending<'s>>
where
    ID: Identity + 'd,
    A: app::Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Report<conn::Id<'d, ID>, Key, Error, Sink: link::Wire<'d, W, ID, runtime::Build<A::Build>>>,
    M: Transport<'d, ID>,
    D: control::Policy<'d, Key, timers::Critical<'d>>,
    D::State: control::State<'d, Key, Due: Into<A::Due>>,
    'd: 'w,
    'w: 's,
    B: data::Payload<'d> + outputs::Carry<'d>,
{
    let mut source = input::Source::new(head, consumed);
    if consumed != 0 && source.advance().is_break() {
        return source.settle();
    }
    turn::<false, _, _, _, _, _, _, _>(
        host,
        state,
        conn,
        driver,
        Some(&mut source),
        schedule::Egress::Unchanged,
    );
    source.settle()
}

pub(super) fn drain<'w, 'd, ID, A, W, P, M, D, B>(
    mode: &mut M,
    fault: &mut P,
    state: &mut State<'d, ID, A, D>,
    conn: &mut Context<'_, 'w, 'd, ID, A, W, B, M>,
    driver: &mut driver::Local<'d>,
) -> handler::Drain
where
    ID: Identity + 'd,
    A: app::Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Report<conn::Id<'d, ID>, Key, Error, Sink: link::Wire<'d, W, ID, runtime::Build<A::Build>>>,
    M: Transport<'d, ID>,
    D: control::Policy<'d, Key, timers::Critical<'d>>,
    'd: 'w,
    B: data::Payload<'d> + outputs::Carry<'d>,
{
    let (status, end) = match state.begin() {
        ops::Drain::Complete => (handler::Drain::Complete, End::Closing),
        ops::Drain::Pending if !state.carrier.protocol().has_output() => {
            return handler::Drain::Pending;
        }
        ops::Drain::Pending => (
            handler::Drain::Pending,
            State::<'d, ID, A, D>::finish(&state.app, &mut state.carrier),
        ),
    };
    listener::finish::<A, _, _, _, _>(state.carrier.egress(), conn, driver, end, mode, fault);
    status
}

pub(super) fn turn<'s, 'w, 'd, const TIMEOUT: bool, ID, A, W, P, M, D, B>(
    host: pin::Pin<&mut App<'d, ID, A, W, P, M, D>>,
    state: &mut State<'d, ID, A, D>,
    conn: &mut Context<'_, 'w, 'd, ID, A, W, B, M>,
    driver: &mut driver::Local<'d>,
    mut source: Option<&mut input::Source<'s, 'w, 'd, W, ID::Path>>,
    mut egress: schedule::Egress,
) -> handler::Timeout<'d>
where
    ID: Identity + 'd,
    A: app::Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Report<conn::Id<'d, ID>, Key, Error, Sink: link::Wire<'d, W, ID, runtime::Build<A::Build>>>,
    M: Transport<'d, ID>,
    D: control::Policy<'d, Key, timers::Critical<'d>>,
    D::State: control::State<'d, Key, Due: Into<A::Due>>,
    'd: 'w,
    B: data::Payload<'d> + outputs::Carry<'d>,
{
    if TIMEOUT && !D::State::ENABLED && !A::TIMING {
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
    let mut this = host.project();
    let native = &mut state.carrier;
    let app = &mut state.app;
    let cfg = &this.plan.config;
    let mut view = control::Project::new(this.mode, &mut state.deadlines, now);
    let expiry = this
        .app
        .as_mut()
        .expire(app, native, id, &mut view, &mut egress);
    let turn = run::Turn::<Timed<'_, 'd, ID, A, P, M, D>, _> {
        owner: id,
        limits: cfg,
        work,
        now,
        clock: this.clock,
        wake,
        mode: &mut view,
        report: this.fault,
    };
    let mut result = match expiry {
        Deadline::Ready if native.state().lifecycle().is_closing() => {
            if let Some(source) = source.as_deref_mut() {
                source.discard();
            }
            Ok(drain::Progress::default())
        }
        Deadline::Ready => this.app.as_mut().drive::<W, _>(
            app,
            input::Ingress::new((native, source.as_deref_mut())),
            this.execution,
            run::Turn {
                mode: turn.mode,
                report: turn.report,
                ..turn
            },
            driver,
            egress,
        ),
        _ => Ok(drain::Progress::default()),
    };
    if source.as_deref().is_some_and(input::Source::is_failed) {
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
    {
        let input = source.is_some();
        let open = !conn.control().is_closing();
        if (input && resume)
            || ((input || open) && native.protocol().has_output())
            || (open && matches!(conn.pending(), egress::Pending::Present))
        {
            result = Ok(drain::Progress::default());
        }
    }
    if resume {
        wake.wake();
    }
    if A::ARM_AFTER_FLUSH && result.is_ok() && matches!(expiry, Deadline::Ready) {
        while let Some(end) = State::<'d, ID, A, D>::settle(app, native) {
            let posted = listener::finish::<A, _, _, _, _>(
                native.egress(),
                conn,
                driver,
                end,
                turn.mode.mode,
                turn.report,
            );
            if posted == schedule::Egress::Unchanged {
                break;
            }
            if native.state().lifecycle().is_closing() {
                continue;
            }
            match this.app.as_mut().drive::<W, _>(
                app,
                input::Ingress::new((native, None)),
                this.execution,
                run::Turn {
                    mode: turn.mode,
                    report: turn.report,
                    ..turn
                },
                driver,
                posted,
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
                        && (native.protocol().has_output()
                            || matches!(conn.pending(), egress::Pending::Present)) => {}
                Err(error) => {
                    result = Err(error);
                    break;
                }
            }
        }
    }
    let (mut change, alarm) = view.finish();
    if matches!(expiry, Deadline::Ready)
        && let Some(timer) = D::controller(&mut state.deadlines)
        && timers::Critical::observe_head(timer, native, now) == control::Change::Changed
    {
        change = control::Change::Changed;
    }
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
        native.goaway(code);
        listener::finish::<A, _, _, _, _>(
            native.egress(),
            conn,
            driver,
            End::Close(close),
            this.mode,
            this.fault,
        );
        return handler::Timeout::CloseAfter;
    }
    let closing = native.state().lifecycle().is_closing();
    let due = if TIMEOUT
        || ((!A::ARM_AFTER_FLUSH || !closing)
            && (A::TIMING || matches!(change, control::Change::Changed)))
    {
        let deadline = Scheduled::first(
            state.deadlines.deadline(),
            this.app.as_ref().get_ref().deadline(app),
        );
        if !TIMEOUT && let Err(cause) = try_sync(deadline, conn) {
            conn.reject(conn::Failure::Deadline(cause));
            native.goaway(numbers::ErrorCode::InternalError);
            listener::finish::<A, _, _, _, _>(
                native.egress(),
                conn,
                driver,
                End::Close(Stated::Timeout),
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
    if matches!(expiry, Deadline::Expired | Deadline::Wake) && !resume {
        wake.wake();
    }
    if !A::ARM_AFTER_FLUSH
        && let Some(end) = State::<'d, ID, A, D>::settle(app, native)
    {
        listener::finish::<A, _, _, _, _>(
            native.egress(),
            conn,
            driver,
            end,
            this.mode,
            this.fault,
        );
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
