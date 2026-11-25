use std::{mem, ops::ControlFlow};

use dope::core::driver::schedule::clock;
use sark_core::manifold::{
    schedule,
    server::{self, Connection as _, drain},
    stream::Section,
};
use sark_h2::{conn::event, server::app};
use state::active;

use crate::server::{
    call::Handler,
    calls,
    config::Limits,
    egress,
    runtime::{
        Connection, policy,
        run::Failure,
        state::{self, Store, lanes, storage::Storage as _},
    },
    service::{handler::Production, timers},
};

pub(super) struct Driver<'a, X, O, P> {
    pub(super) exec: &'a mut X,
    pub(super) owner: O,
    pub(super) report: &'a mut P,
    pub(super) limits: &'a Limits,
}

pub(super) trait Mode<'d>: state::Timing<'d> {
    fn has_output<'r>(
        now: clock::Moment<'d>,
        times: &Self::State<'r, 'd>,
        active: &active::Signals,
        cursor: usize,
        retries: usize,
    ) -> bool {
        active.has_output()
            || active.blocked(cursor, retries).is_some()
            || <Self as state::Timing<'d>>::deadline(times).is_some_and(|at| at <= now)
    }

    fn poll<'r, T>(
        now: clock::Moment<'d>,
        state: &mut Store<'r, 'd, T, Self>,
        active: &'r active::Signals,
    ) -> Option<active::Entry<'r>>;

    fn output<'a, 'r: 'a>(
        now: clock::Moment<'d>,
        entry: active::Entry<'r>,
        times: &'a mut Self::State<'r, 'd>,
    ) -> timers::Output<'a, 'r, 'd, Self>
    where
        'd: 'a;
}

impl<'d> Mode<'d> for timers::Off {
    fn poll<'r, T>(
        _: clock::Moment<'d>,
        state: &mut Store<'r, 'd, T, Self>,
        active: &'r active::Signals,
    ) -> Option<active::Entry<'r>> {
        state.poll_output(active)
    }

    fn output<'a, 'r: 'a>(
        _: clock::Moment<'d>,
        _: active::Entry<'r>,
        _: &'a mut Self::State<'r, 'd>,
    ) -> timers::Output<'a, 'r, 'd, Self>
    where
        'd: 'a,
    {
        timers::Output::<Self>::new()
    }
}

impl<'d> Mode<'d> for timers::On {
    fn poll<'r, T>(
        now: clock::Moment<'d>,
        state: &mut Store<'r, 'd, T, Self>,
        active: &'r active::Signals,
    ) -> Option<active::Entry<'r>> {
        if let Some(entry) = state.output_deadlines.pop(now)
            && matches!(state.calls.production(entry.key()), Some(Production::Ready))
        {
            entry.output();
        }
        state.poll_output(active)
    }

    fn output<'a, 'r: 'a>(
        now: clock::Moment<'d>,
        entry: active::Entry<'r>,
        times: &'a mut Self::State<'r, 'd>,
    ) -> timers::Output<'a, 'r, 'd, Self>
    where
        'd: 'a,
    {
        timers::Output::<Self>::new(entry, now, times)
    }
}

impl<'a, 'r, 'd, X, O, P> Driver<'a, X, O, P>
where
    O: Copy + Eq + 'd,
    X: policy::Dispatch<'d, O, Target = active::Entry<'r>>,
    X::Timer: Mode<'d>,
    P: app::Diagnostic<Failure, O>,
    X::Storage<Store<'r, 'd, Handler<X::Call, X::State>, X::Timer>>:
        state::storage::Storage<'r, 'd, Handler<X::Call, X::State>, X::Timer>,
{
    pub(super) fn egress<E, H>(
        &mut self,
        state: &mut Store<'r, 'd, Handler<X::Call, X::State>, X::Timer>,
        conn: &mut Connection<'d, E>,
        active: &active::Signals,
        egress: schedule::Egress,
        http: &mut H,
    ) -> (schedule::Report, active::Edge)
    where
        E: event::Evidence,
        H: app::Exchange<'d, super::Service<'r, X>, E, O>,
    {
        let (report, released) = {
            let Store {
                calls,
                egress: output,
                output_deadlines: times,
                call_deadlines: book,
                ..
            } = state;
            let calls::Store { records, data, messages } = calls;
            while let Some(wake) = conn.poll_wake() {
                http.wake(wake);
                records.wake(wake);
            }
            if matches!(egress, schedule::Egress::Released) {
                records.wake_egress();
            }
            let mut driver = egress::driver::Driver {
                exec: &mut *self.exec,
                owner: self.owner,
                report: &mut *self.report,
                connection: conn,
                store: output,
                data,
                messages,
                times,
                deadlines: book,
                released: egress::Release::default(),
            };
            let report = records.drive(&mut driver);
            (report, driver.released)
        };
        state.release(released);
        let edge = if active
            .blocked(state.work.waiting, state.work.retries)
            .is_some()
        {
            active::Edge::Wake
        } else {
            active::Edge::None
        };
        (report, edge)
    }

    /// The turn time is fixed, and new call deadlines use positive durations,
    /// so only the initial due set needs draining. Output callbacks can add
    /// due output timers, which remain polled by the lane loop.
    pub(super) fn drain<E, H>(
        &mut self,
        state: &mut state::State<
            'r,
            X::Storage<Store<'r, 'd, Handler<X::Call, X::State>, X::Timer>>,
        >,
        conn: &mut Connection<'d, E>,
        turn: &mut app::Turn<'_, '_, '_, 'd, O>,
        http: &mut H,
    ) -> Result<drain::Progress, app::Error<Failure>>
    where
        E: event::Evidence,
        H: app::Exchange<'d, super::Service<'r, X>, E, O>,
    {
        let now = turn.driver().driver_ref().clock().now();
        let owner = self.owner;
        let work = turn.work();
        let wake = turn.wake();
        let active = state.active.get();
        let mut drain = drain::Events::new(work);
        let store = match state.storage.entry() {
            ControlFlow::Continue(store) => Some(store),
            ControlFlow::Break((storage, capacity)) => 'cold: {
                while conn.has_event() {
                    let Some(event) = http.next(conn, &mut drain, None, self.report)
                        .map_err(app::Error::Connection)?
                    else {
                        break;
                    };
                    if matches!(
                        event,
                        server::Event::Head {
                            section: Section::Initial,
                            ..
                        }
                    ) {
                        break 'cold Some(
                            self.try_ready(storage, capacity, conn, turn, active, now, event)?,
                        );
                    }
                }
                None
            }
        };
        let mut tasks = drain::Progress::default();
        let rearm = if let Some(store) = store {
            'work: {
                let state = &mut *store;
                while state.deadline().is_some_and(|at| at <= now) {
                    let Some(_permit) = drain.permit() else {
                        break 'work;
                    };
                    let Some(key) = state.pop_deadline(now) else {
                        conn.fail();
                        break 'work;
                    };
                    if let Some(entry) = state.calls.entry(key) {
                        self.fail(
                            state,
                            conn,
                            crate::Status::from_code(crate::Code::DeadlineExceeded),
                            entry,
                        );
                    }
                }
                loop {
                    let state = &mut *store;
                    if mem::take(&mut state.egress_released) {
                        self.egress(
                            state,
                            conn,
                            active,
                            schedule::Egress::Released,
                            http,
                        );
                    }
                    let cursor = state.work.waiting;
                    let retries = state.work.retries;
                    let mut plane = state.work.plane;
                    let selected = 'pick: {
                        for _ in 0..if X::TASKS { 5 } else { 3 } {
                            let ready = match plane {
                                lanes::Kind::Protocol if conn.has_event() => Some(lanes::Kind::Protocol),
                                lanes::Kind::Semantic if active.has_semantic() => Some(lanes::Kind::Semantic),
                                lanes::Kind::Output
                                    if X::completion().is_none()
                                        && X::Timer::has_output(
                                            now, &state.output_deadlines, active, cursor, retries,
                                        ) => Some(lanes::Kind::Output),
                                lanes::Kind::Completion(()) => match X::completion() {
                                    Some(permission) if active.has_output() =>
                                        Some(lanes::Kind::Completion(permission)),
                                    Some(_) | None => None,
                                },
                                lanes::Kind::Task if X::TASKS && self.exec.has_tasks(owner) =>
                                    Some(lanes::Kind::Task),
                                _ => None,
                            };
                            if let Some(ready) = ready {
                                state.work.plane = plane.next(X::TASKS);
                                break 'pick Some(ready);
                            }
                            plane = plane.next(X::TASKS);
                        }
                        None
                    };
                    match selected {
                        Some(lanes::Kind::Protocol) => {
                            let Some(event) =
                                http.next(conn, &mut drain, Some(store), self.report)
                                    .map_err(app::Error::Connection)?
                            else {
                                break;
                            };
                            self.event(now, store, conn, turn, active, event)
                                .map_err(Failure::Readiness)
                                .map_err(app::Error::Application)?;
                        }
                        Some(lanes::Kind::Semantic) => {
                            let Some(_permit) = drain.permit() else {
                                break;
                            };
                            let Some(entry) = state.poll_ready::<0>(active) else {
                                conn.fail();
                                break;
                            };
                            self.semantic(state, conn, turn, entry);
                        }
                        Some(lanes::Kind::Output) => {
                            let Some(_permit) = drain.permit() else {
                                break;
                            };
                            let Some(entry) = X::Timer::poll(now, state, active) else {
                                conn.fail();
                                break;
                            };
                            if let Err(status) = self.output(now, state, conn, entry) {
                                self.fail(state, conn, status, entry);
                            }
                        }
                        Some(lanes::Kind::Completion(permission)) => {
                            let Some(_permit) = drain.permit() else {
                                break;
                            };
                            let Some(entry) = state.poll_ready::<1>(active) else {
                                conn.fail();
                                break;
                            };
                            if let Err(status) = self.completion(permission, state, conn, entry) {
                                self.fail(state, conn, status, entry);
                            }
                            self.exec.wake_tasks();
                        }
                        Some(lanes::Kind::Task) => {
                            tasks = self.exec.drive_tasks(owner, work, turn.driver());
                            self.egress(
                                state,
                                conn,
                                active,
                                schedule::Egress::Unchanged,
                                http,
                            );
                            break;
                        }
                        None => {
                            let (_, edge) = self.egress(
                                state,
                                conn,
                                active,
                                schedule::Egress::Unchanged,
                                http,
                            );
                            match edge {
                                active::Edge::None => break,
                                active::Edge::Wake => {}
                            }
                        }
                    }
                }
            }
            let state = &*store;
            if X::TASKS && self.exec.has_tasks(owner) {
                tasks.exhaust();
            }
            let task = X::TASKS && active.has_work();
            let output = X::completion().is_none()
                && X::Timer::has_output(
                    now,
                    &state.output_deadlines,
                    active,
                    state.work.waiting,
                    state.work.retries,
                );
            conn.has_event()
                || state.deadline().is_some_and(|at| at <= now)
                || state.egress_released
                || task
                || output
                || state.calls.has_runnable()
        } else {
            let pending = conn.has_event();
            if !pending {
                while let Some(wake) = conn.poll_wake() {
                    http.wake(wake);
                }
            }
            pending
        };
        let mut result = drain.finish();
        result.merge(tasks);
        if rearm && !result.is_exhausted() {
            wake.wake();
        }
        Ok(result)
    }

    #[inline(never)]
    fn try_ready<'s, E: event::Evidence>(
        &mut self,
        storage: &'s mut X::Storage<Store<'r, 'd, Handler<X::Call, X::State>, X::Timer>>,
        capacity: app::Capacity,
        conn: &mut Connection<'d, E>,
        turn: &mut app::Turn<'_, '_, '_, 'd, O>,
        active: &'r active::Signals,
        now: clock::Moment<'d>,
        event: server::Event<Connection<'d, E>>,
    ) -> Result<&'s mut Store<'r, 'd, Handler<X::Call, X::State>, X::Timer>, app::Error<Failure>>
    where
        X::Storage<Store<'r, 'd, Handler<X::Call, X::State>, X::Timer>>:
            state::storage::Storage<'r, 'd, Handler<X::Call, X::State>, X::Timer>,
    {
        let store = Store::try_new(self.limits, capacity, X::BUFFERED)
            .map_err(Failure::Build)
            .map_err(app::Error::Application)?;
        let store = storage.insert(store);
        store.work.plane = lanes::Kind::Semantic;
        self.event(now, store, conn, turn, active, event)
            .map_err(Failure::Readiness)
            .map_err(app::Error::Application)?;
        Ok(store)
    }

    pub(super) fn fail<E: event::Evidence>(
        &mut self,
        state: &mut Store<'r, 'd, Handler<X::Call, X::State>, X::Timer>,
        conn: &mut Connection<'d, E>,
        status: crate::Status,
        entry: active::Entry<'r>,
    ) {
        self.cancel(state, entry);
        state.send_error(conn, status, entry, self.owner, self.report)
    }

    pub(super) fn complete<E: event::Evidence>(
        &mut self,
        state: &mut Store<'r, 'd, Handler<X::Call, X::State>, X::Timer>,
        conn: &mut Connection<'d, E>,
        entry: active::Entry<'r>,
    ) {
        <X::Timer as state::Timing<'d>>::cancel(&mut state.output_deadlines, entry);
        self.cancel(state, entry);
        state.complete(conn, entry);
    }

    pub(super) fn cancel(
        &mut self,
        state: &mut Store<'r, 'd, Handler<X::Call, X::State>, X::Timer>,
        entry: active::Entry<'r>,
    ) {
        let Some(call) = state.calls.handler_mut(entry.key()) else {
            return;
        };
        self.exec.cancel(self.owner, entry, call)
    }
}
