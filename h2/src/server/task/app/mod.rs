use crate::server::app as semantic;
use dope::core::{driver::route::Identity, random};
use sark_http::payload::compress::dynamic::hash;

use crate::server::{
    runtime::{
        input::{Drain as _, Fault as _},
        output::{self, flush},
    },
    task::Carrier,
};
mod drive;
mod handoffs;
mod header;
mod inputs;
pub(in crate::server::task) mod retire;
mod turn;
use std::{marker, pin};

use dope::core::driver;
use dope::core::driver::schedule::clock;
use dope::core::driver::schedule::ready::task::owner;
use dope::manifold::app::receive;
use dope::manifold::app::receive::limits::Budget;
use dope::manifold::network::listener::conn::{Ctx, Id, Ref, deadline};
use dope::manifold::network::listener::handler;
use dope::manifold::network::connection::egress::exec;
use dope::manifold::network::connection::pool::recv::input::Execution;
use dope::manifold::network::connection::slot::types::CloseGate;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::scoped;
pub(in crate::server::task) use drive::{Drive, reset_output};
use handler::send;
use o3::{buffer::resident, depot::capacity, mem::{quota, slot}};
use sark_core::{
    decode::request,
    duplex,
    life::owners,
    manifold::{
        schedule,
        server::drain,
        task::app::Runtime,
    },
};

use crate::{
    conn::{self, Error, config::Validated, machine::ops::Drain},
    frame::numbers,
    server::{
        self,
        runtime::{app::Fault, input, startup::Failure},
        state, task,
        task::{
            app::turn::schedule::Schedule,
            book,
            response::{deadline::Deadline, expiry},
            timers, *,
        },
    },
};

impl<'d, ID: Identity, R, M, D> crate::server::runtime::app::Http<'d, ID>
    for (R, M, D)
where
    R: Runtime<'d>,
    <R::Head as request::Head<'d>>::Start: works::Family,
    D: timers::Policy<'d>,
{
    type Router = R;
    type Tasks = registry::Table<'d, ID, R::Task>;
    type Limits = server::Config;
    type Execution = <<R::Head as request::Head<'d>>::Start as works::Family>::Graph;
    type Mode = M;
    type Deadlines = D;
    type State = State<'d, R, D>;
    type Evidence = crate::conn::event::Retirement;
}

impl<'d, ID: Identity + 'd, R, W, M, D, P, A> crate::server::runtime::app::App<'d, ID, A, W, P, resident::Shared<'d>, (R, M, D)>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    A: service::Select<'d, R>,
    W: wire::Spec + 'd,
    D: timers::Policy<'d>,
    <R::Head as request::Head<'d>>::Start: works::Family,
{
    pub(in crate::server) fn try_task(
        router: R,
        limits: server::Config,
        resident: usize,
        mut machine: crate::conn::config::Config,
        task_cap: usize,
        mode: M,
        deadlines: D,
        fault: P,
        service: A,
        retention: A::Retention,
    ) -> Result<Self, Failure<std::convert::Infallible>> {
        machine.local_settings.enable_connect_protocol = <R as duplex::Application<'d>>::CONNECT;
        let quota = capacity::Count::try_from(task_cap).map_err(Failure::TaskCapacity)?;
        let Some(quota) = quota.nonzero() else {
            return Err(Failure::ZeroTaskCapacity);
        };
        let tasks = registry::Table::try_new(quota).map_err(Failure::Tasks)?;
        Ok(Self {
            router,
            tasks,
            limits,
            machine: Validated::new(machine).map_err(Failure::Protocol)?,
            execution: Default::default(),
            mode,
            deadlines,
            app: service,
            retention: Budget::new(A::retention(&retention), resident),
            fault,
            wire: marker::PhantomData,
        })
    }


    fn flush_transport<C: output::State<'d>>(
        state: &mut C,
        conn: &mut Ctx<'_, '_, 'd, ID, W, resident::Shared<'d>, M::Tag, exec::Guaranteed<A::Egress>>,
        driver: &mut driver::Context<'_, 'd>,
        error: Option<numbers::ErrorCode>,
        mode: &mut M,
        fault: &mut P,
    ) where
        A: semantic::Application<'d, crate::conn::event::Retirement, Id<'d, ID>>,
        M: Transport<'d, ID>,
        P: Fault<'d, W, A::Failure, ID, task::Build<A::Build>>,
    {
        if let Err((cause, _)) = flush::finish(state, conn, driver, error, mode) {
            if A::ENABLED {
                fault.output(conn.id(), cause);
            } else {
                mode.diagnostic(&cause);
            }
        }
    }

    fn finish_transport<C: output::State<'d>>(
        state: &mut C,
        conn: &mut Ctx<'_, '_, 'd, ID, W, resident::Shared<'d>, M::Tag, exec::Guaranteed<A::Egress>>,
        driver: &mut driver::Context<'_, 'd>,
        error: semantic::Error<A::Failure>,
        mode: &mut M,
        fault: &mut P,
    ) where
        A: semantic::Application<'d, crate::conn::event::Retirement, Id<'d, ID>>,
        M: Transport<'d, ID>,
        P: Fault<'d, W, A::Failure, ID, task::Build<A::Build>>,
    {
        let code = match error {
            semantic::Error::Connection(ref cause) if !A::ENABLED => {
                mode.diagnostic(cause);
                numbers::ErrorCode::from(cause)
            }
            cause => fault.failed(conn.id(), cause),
        };
        Self::flush_transport(state, conn, driver, Some(code), mode, fault);
    }

    fn arm_transport<C: output::State<'d>>(
        state: &mut C,
        conn: &mut Ctx<'_, '_, 'd, ID, W, resident::Shared<'d>, M::Tag, exec::Guaranteed<A::Egress>>,
        driver: &mut driver::Context<'_, 'd>,
        arm: Result<(), deadline::Error>,
        mode: &mut M,
        fault: &mut P,
    ) -> Sync
    where
        A: semantic::Application<'d, crate::conn::event::Retirement, Id<'d, ID>>,
        M: Transport<'d, ID>,
        P: Fault<'d, W, A::Failure, ID, task::Build<A::Build>>,
    {
        match arm {
            Ok(()) => Sync::Armed,
            Err(cause) => {
                conn.reject_deadline(cause);
                Self::flush_transport(
                    state,
                    conn,
                    driver,
                    Some(numbers::ErrorCode::InternalError),
                    mode,
                    fault,
                );
                Sync::Finished
            }
        }
    }

    #[inline(always)]
    fn deadline(
        timers: &D,
        state: &mut Carrier<'d, ID, R, M, D, A>,
        service: Option<&A>,
    ) -> Option<clock::Deadline<'d>>
    where
        D: timers::Policy<'d>,
        A: semantic::Timed<'d, crate::conn::event::Retirement, Id<'d, ID>>,
    {
        timers::Policy::controller(timers, &mut state.http.deadlines)
            .and_then(|timer| timer.deadline())
            .into_iter()
            .chain(service.and_then(|service| service.deadline(&state.app)))
            .min()
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, R, W, M, D, P, S, A> handler::Scoped<'w, 'd, ID>
    for crate::server::runtime::app::App<'d, ID, A, W, P, resident::Shared<'d>, (R, M, D)>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    A: service::Select<'d, R> + semantic::Timed<'d, crate::conn::event::Retirement, Id<'d, ID>>,
    R::Head: request::Head<'d, Start = S>,
    W: Execution + 'd,
    receive::Scoped<true>: receive::Mode<W>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d>,
    P: Fault<'d, W, A::Failure, ID, task::Build<A::Build>>,
    S: Schedule<'d, R>,
{
    fn retention(&self) -> Budget {
        self.retention
    }

    fn scoped_chunk<'s, 'e>(
        self: pin::Pin<&mut Self>,
        app_state: &mut Self::Conn,
        mut conn: Ctx<'e, 'w, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        chunk: scoped::Input<'s, 'w, 'd, W>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>> {
        let id = conn.id();
        let parent = conn.wake_target();
        let work = conn.work();
        let mut this = self.project();
        let limits = *this.limits;
        let mut source = input::Turn::<W>::new(chunk);
        let now = driver.driver_ref().clock().now();
        let (mut result, pending, change, fault) = {
            let state = &mut *app_state;
            let mut mode =
                state::Projection::new(this.mode, &mut state.http.deadlines, now, this.deadlines);
            let book = &mut state.http.book;
            let connection = &mut state.carrier;
            let index = &mut state.http.task_index;
            let expiry = expiry::apply(
                mode.poll_due(),
                this.router.as_mut(),
                this.tasks,
                id,
                index,
                book,
                connection,
                &mut mode,
            );
            let result = 'events: {
                match expiry {
                    Deadline::Ready => {}
                    Deadline::Critical => {
                        break 'events Err(semantic::Error::Connection(conn::Error::CriticalDeadline));
                    }
                    Deadline::Expired | Deadline::Wake => break 'events Ok(expiry),
                }
                let mut run = drive::Drive {
                    router: this.router.as_mut(),
                    tasks: this.tasks,
                    conn: id,
                    parent,
                    index,
                    state: book,
                    limits,
                    mode: &mut mode,
                };
                let result = {
                    let turn = semantic::Turn::new(id, work, parent, driver);
                    input::Read {
                        app: &mut *this.app,
                        state: &mut state.app,
                        connection,
                        http: &mut run,
                        turn,
                        egress: schedule::Egress::Unchanged,
                        report: &mut *this.fault,
                    }.read(&mut source)
                };
                if source.is_failed() {
                    return source.settle();
                }
                run.mode.observe_head(connection);
                let progress = match result {
                    Ok(progress) => progress,
                    Err(error)
                        if error.connection().is_some_and(conn::Error::is_pressure)
                            && connection.ingress().is_blocked()
                            && run.can_resume(connection) =>
                    {
                        drain::Progress::default()
                    }
                    Err(error) => break 'events Err(error),
                };
                let scope = owner::Scope::Exact(owner::Owner::from(id));
                if progress.is_exhausted() {
                    parent.wake();
                } else if Runtime::has_work(run.router.as_ref(), scope)
                    && run
                        .reborrow()
                        .batch::<A, _>(connection, work, driver, this.fault)
                        .is_exhausted()
                {
                    parent.wake();
                }
                book::wakes::<ID, R, A>(run.state, connection, parent, &mut state.app);
                Ok(expiry)
            };
            let (change, fault) = mode.finish();
            let pending = S::is_ready(book, connection);
            (result, pending, change, fault)
        };
        if let (Err(error), None) = (&result, &fault)
            && input::pending(app_state, &mut conn, error)
        {
            result = Ok(Deadline::Ready);
        }
        let arm = if (A::ENABLED && result.is_ok())
            || (!A::ENABLED && matches!(change, timers::Change::Changed))
        {
            let deadline = Self::deadline(this.deadlines, &mut *app_state, Some(this.app));
            Some(state::try_sync(deadline, &mut conn))
        } else {
            None
        };
        if let Some(fault) = fault {
            result = Err(semantic::Error::Connection(conn::Error::Deadline(fault)));
        }
        if matches!(&result, Ok(Deadline::Wake)) {
            parent.wake();
        }
        if pending {
            parent.wake();
        }
        let scope = owner::Scope::Exact(owner::Owner::from(id));
        Runtime::wake(this.router.as_mut(), scope);
        if let Some(arm) = arm
            && matches!(
                Self::arm_transport(app_state, &mut conn, driver, arm, this.mode, this.fault),
                Sync::Finished
            )
        {
            return Ok(receive::Outcome::Continue);
        }
        if result.is_err() {
            source.discard();
        }
        if result.is_ok() {
            let state = &mut *app_state;
            state.finish_drain(A::activity(&state.app));
        }
        match result {
            Ok(_) => Self::flush_transport(app_state, &mut conn, driver, None, this.mode, this.fault),
            Err(error) => Self::finish_transport(app_state, &mut conn, driver, error, this.mode, this.fault),
        }
        source.settle()
    }
}

impl<'d, ID: Identity + 'd, R, W, M, D, P, A> handler::Application<'d, ID>
    for crate::server::runtime::app::App<'d, ID, A, W, P, resident::Shared<'d>, (R, M, D)>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    A: service::Select<'d, R> + semantic::Timed<'d, crate::conn::event::Retirement, Id<'d, ID>>,
    W: Execution + 'd,
    receive::Scoped<true>: receive::Mode<W>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d>,
    P: Fault<'d, W, A::Failure, ID, task::Build<A::Build>>,
    <R::Head as request::Head<'d>>::Start: Schedule<'d, R>,
{
    type Conn = Carrier<'d, ID, R, M, D, A>;
    type Build = task::Build<A::Build>;
    type Wire = W;
    type WireFailure = Self;
    type Retirement = task::Retire;
    type Egress = resident::Shared<'d>;
    type EgressTag = M::Tag;
    type EgressMode = exec::Guaranteed<A::Egress>;
    type Input = receive::Scoped<true>;
    type Send = send::Run;

    fn released(
        self: pin::Pin<&mut Self>,
        conn: Id<'d, ID>,
        egress: slot::Occupied<'_, Self::Egress>,
        tag: Self::EgressTag,
        cause: handler::Disposition,
    ) {
        let this = self.project();
        if let Some(effect) = <M as Transport<'d, ID>>::release(egress, tag, cause) {
            owners::Projection::new(this.mode)
                .apply(sark_http::owner::Effect::new(
                    identify(conn, *effect.key()), effect.charge(), effect.change(),
                ));
        }
    }

    fn is_gated(conn: &Self::Conn) -> bool {
        conn.carrier.status().input_blocked()
    }

    fn is_blocked(
        self: pin::Pin<&Self>,
        app_state: &Self::Conn,
        _: Ref<'_, '_, 'd, ID, W>,
    ) -> bool {
        !app_state.carrier.output().is_empty()
    }

    fn deadline(self: pin::Pin<&Self>, _: clock::Clock<'_, 'd>) -> Option<clock::Deadline<'d>> {
        None
    }

    fn timing(&self) -> handler::Timing {
        if D::ENABLED || A::ENABLED {
            handler::Timing::managed()
        } else {
            handler::Timing::default()
        }
    }

    fn timeout<'e>(
        self: pin::Pin<&mut Self>,
        app_state: &mut Self::Conn,
        mut conn: Ctx<'e, '_, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> handler::Timeout<'d> {
        let mut this = self.project();
        let service = this.app;
        let fault = this.fault;
        let limits = *this.limits;
        let id = conn.id();
        if !D::ENABLED && !A::ENABLED {
            return handler::Timeout::Discard;
        }
        let parent = conn.wake_target();
        let work = conn.work();
        let now = driver.driver_ref().clock().now();
        let turn = 'deadline: {
            let state = &mut *app_state;
            let mut mode =
                state::Projection::new(this.mode, &mut state.http.deadlines, now, this.deadlines);
            let book = &mut state.http.book;
            let connection = &mut state.carrier;
            let turn = expiry::apply(
                mode.poll_due(),
                this.router.as_mut(),
                this.tasks,
                id,
                &mut state.http.task_index,
                book,
                connection,
                &mut mode,
            );
            if A::ENABLED && matches!(turn, Deadline::Ready) {
                let mut run = Drive {
                    router: this.router.as_mut(),
                    tasks: this.tasks,
                    conn: id,
                    parent,
                    index: &mut state.http.task_index,
                    state: book,
                    limits,
                    mode: &mut mode,
                };
                let turn = semantic::Turn::new(id, work, parent, driver);
                let progress = match (input::Read {
                    app: &mut *service,
                    state: &mut state.app,
                    connection,
                    http: &mut run,
                    turn,
                    egress: schedule::Egress::Unchanged,
                    report: &mut *fault,
                }).drain(false) {
                    Ok(progress) => progress,
                    Err(error) => break 'deadline Err(error),
                };
                if progress.is_exhausted() {
                    parent.wake();
                }
            }
            let (_, error) = mode.finish();
            match error {
                Some(error) => Err(semantic::Error::Connection(Error::Deadline(error))),
                None => Ok(turn),
            }
        };
        let turn = match turn {
            Ok(turn) => turn,
            Err(error) => {
                Self::finish_transport(app_state, &mut conn, driver, error, this.mode, fault);
                return handler::Timeout::CloseAfter;
            }
        };
        let due = Self::deadline(this.deadlines, &mut *app_state, Some(service));
        if matches!(turn, Deadline::Wake | Deadline::Expired) {
            conn.wake_target().wake();
        }
        if matches!(turn, Deadline::Critical) {
            Self::finish_transport(
                app_state,
                &mut conn,
                driver,
                Error::CriticalDeadline.into(),
                this.mode,
                fault,
            );
            return handler::Timeout::CloseAfter;
        }
        let state = &mut *app_state;
        let drain = state.finish_drain(A::activity(&state.app));
        if !app_state.carrier.output().is_empty() || matches!(drain, handler::Drain::Complete) {
            Self::flush_transport(app_state, &mut conn, driver, None, this.mode, fault);
        }
        let update = due.map_or(handler::Deadline::Clear, handler::Deadline::Arm);
        handler::Timeout::Continue(update)
    }

    fn drain<'e>(
        self: pin::Pin<&mut Self>,
        app_state: &mut Self::Conn,
        mut conn: Ctx<'e, '_, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> handler::Drain {
        let this = self.project();
        let done = {
            let state = &mut *app_state;
            let activity = state.activity(A::activity(&state.app));
            let drain = state.carrier.control().drain(activity);
            match (drain, state.carrier.status().is_closing()) {
                (Drain::Complete, _) | (Drain::Pending, true) => handler::Drain::Complete,
                (Drain::Pending, false) => handler::Drain::Pending,
            }
        };
        if !app_state.carrier.output().is_empty() {
            Self::flush_transport(app_state, &mut conn, driver, None, this.mode, this.fault);
        }
        done
    }

    fn connection(self: pin::Pin<&Self>, seed: &random::Seed) -> Result<Self::Conn, Self::Build> {
        let this = self.get_ref();
        let config = &this.machine;
        let domain = config.stream_count();
        let timers =
            timers::Policy::state(&this.deadlines, domain).map_err(task::Build::Deadlines)?;
        let capacity = semantic::Capacity::new(domain, config.data_events().raw());
        let carrier = conn::machine::Connection::from_runtime_seed(
            config,
            hash::Seed::new(seed),
            conn::ingress::PrefacePhase::Magic,
        )
        .map_err(task::Build::Connection)?;
        let book = book::Book::try_new(domain).map_err(task::Build::Book)?;
        Ok(crate::server::runtime::app::State {
            carrier,
            http: State {
                book,
                task_index: registry::Index::try_new(domain).map_err(task::Build::Tasks)?,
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
        app_state: &Self::Conn,
        conn: Ref<'_, '_, 'd, ID, W>,
    ) -> CloseGate {
        if app_state.carrier.output().is_empty() || conn.is_terminal() {
            CloseGate::Immediate
        } else {
            CloseGate::Deferred
        }
    }

    fn accept<'e>(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        conn: Ctx<'e, '_, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
    ) -> receive::Outcome {
        let this = self.project();
        let id = conn.id();
        let owner = owner::Owner::from(id);
        if let Err(cause) = Runtime::register(this.router.as_ref(), owner) {
            life::Mode::diagnostic(this.mode, &cause);
            return receive::Outcome::Failed(receive::Failure::Contract);
        }
        this.mode.observe(life::Event::SessionOpened(id));
        receive::Outcome::Continue
    }

    fn activate<'e>(
        self: pin::Pin<&mut Self>,
        app_state: &mut Self::Conn,
        mut conn: Ctx<'e, '_, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let this = self.project();
        let mut router = this.router;
        let tasks = this.tasks;
        let limits = &*this.limits;
        let exec = this.execution;
        let mode = this.mode;
        let timers = this.deadlines;
        let service = this.app;
        let fault = this.fault;
        let id = conn.id();
        let parent = conn.wake_target();
        let work = conn.work();
        let scope = owner::Scope::Exact(owner::Owner::from(id));
        let task = Runtime::has_work(router.as_ref(), scope);
        let now = driver.driver_ref().clock().now();
        let (mut result, expiry, change, timer_fault) = {
            let state = &mut *app_state;
            let builds = !state.http.book.build_ready.is_empty();
            let input = A::ENABLED
                || state.carrier.ingress().has_event()
                || state.carrier.ingress().is_blocked();
            let output = state.http.book.responses.has_runnable();
            let mut mode = state::Projection::new(mode, &mut state.http.deadlines, now, timers);
            let book = &mut state.http.book;
            let connection = &mut state.carrier;
            let index = &mut state.http.task_index;
            let expiry = expiry::apply(
                mode.poll_due(),
                router.as_mut(),
                tasks,
                id,
                index,
                book,
                connection,
                &mut mode,
            );
            let next = if matches!(expiry, Deadline::Ready) {
                let drive = drive::Drive {
                    router: router.as_mut(),
                    tasks,
                    conn: id,
                    parent,
                    index,
                    state: book,
                    limits: *limits,
                    mode: &mut mode,
                };
                let ready = turn::Ready {
                    build: builds,
                    task,
                    input,
                    output,
                };
                let mut work = turn::Turn::new(
                    drive,
                    connection,
                    work,
                    driver.reborrow(),
                    ready,
                    service,
                    &mut state.app,
                    fault,
                );
                <R::Head as request::Head<'d>>::Start::admit::<ID, _, W, _, _>(exec, &mut work)
            } else {
                quota::Admission::Empty
            };
            let result = match next {
                quota::Admission::Item(Ok(turn::Outcome::Account)) => {
                    <R::Head as request::Head<'d>>::Start::account(exec);
                    Runtime::wake(router.as_mut(), scope);
                    Ok(())
                }
                quota::Admission::Item(Ok(turn::Outcome::Wake)) => {
                    Runtime::wake(router.as_mut(), scope);
                    Ok(())
                }
                quota::Admission::Item(Ok(turn::Outcome::Idle))
                | quota::Admission::Empty
                | quota::Admission::Exhausted => Ok(()),
                quota::Admission::Item(Err(error)) => Err(error),
            };
            mode.observe_head(connection);
            if result.is_ok() {
                book::wakes::<ID, R, A>(book, connection, parent, &mut state.app);
            }
            let (change, error) = mode.finish();
            if <R::Head as request::Head<'d>>::Start::is_ready(book, connection) {
                parent.wake();
            }
            (result, expiry, change, error)
        };
        if let (Err(error), None) = (&result, &timer_fault)
            && input::pending(app_state, &mut conn, error)
        {
            result = Ok(());
        }
        if (A::ENABLED && result.is_ok())
            || (!A::ENABLED && matches!(change, timers::Change::Changed))
        {
            let deadline = Self::deadline(timers, &mut *app_state, Some(service));
            let arm = state::try_sync(deadline, &mut conn);
            if matches!(
                Self::arm_transport(app_state, &mut conn, driver, arm, mode, fault),
                Sync::Finished
            ) {
                return;
            }
        }
        let result = match timer_fault {
            Some(error) => Err(semantic::Error::Connection(conn::Error::Deadline(error))),
            None => result,
        };
        let error = if matches!(expiry, Deadline::Critical) {
            Some(conn::Error::CriticalDeadline.into())
        } else {
            result.err()
        };
        if let Some(error) = error {
            Self::finish_transport(app_state, &mut conn, driver, error, mode, fault);
            return;
        }
        if matches!(expiry, Deadline::Wake) {
            parent.wake();
        }
        if matches!(expiry, Deadline::Expired) {
            if !app_state.carrier.output().is_empty() {
                Self::flush_transport(app_state, &mut conn, driver, None, mode, fault);
            }
            parent.wake();
            return;
        }
        let state = &mut *app_state;
        let drain = state.finish_drain(A::activity(&state.app));
        if !app_state.carrier.output().is_empty() || matches!(drain, handler::Drain::Complete) {
            Self::flush_transport(app_state, &mut conn, driver, None, mode, fault);
        }
    }

    fn close(
        self: pin::Pin<&mut Self>,
        app_state: &mut Self::Conn,
        id: Id<'d, ID>,
    ) {
        let mut this = self.project();
        this.app.close(&mut app_state.app, &mut app_state.carrier, id);
        this.mode.observe(life::Event::SessionClosing(id));
        let state = &mut *app_state;
        let index = &mut state.http.task_index;
        if !index.is_empty() {
            for at in 0..index.capacity() {
                let Some(stream) = index.key_at(at) else {
                    continue;
                };
                let Some((stream, task, unreported)) = this.tasks.take_stream(index, stream) else {
                    continue;
                };
                Runtime::cancel(this.router.as_mut(), task);
                if unreported {
                    this.mode
                        .observe(life::Event::TaskCancelled(identify(id, stream)));
                }
                if state.http.book.responses.entry(stream).is_none() {
                    identify(id, stream).retire(this.mode, life::Outcome::Cancelled);
                }
            }
            index.clear();
        }
        if let Err(cause) = Runtime::try_retire(this.router.as_ref(), owner::Owner::from(id)) {
            life::Mode::diagnostic(this.mode, &cause);
        }
        state.http.book.close::<_, R, _, _>(&mut state.carrier, id, this.mode);
    }
}

impl<'d, ID: Identity + 'd, R, W, M, D, P, A> send::Drive<'d, ID> for crate::server::runtime::app::App<'d, ID, A, W, P, resident::Shared<'d>, (R, M, D)>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    A: service::Select<'d, R> + semantic::Timed<'d, crate::conn::event::Retirement, Id<'d, ID>>,
    W: Execution + 'd,
    receive::Scoped<true>: receive::Mode<W>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d>,
    P: Fault<'d, W, A::Failure, ID, task::Build<A::Build>>,
    <R::Head as request::Head<'d>>::Start: Schedule<'d, R>,
{
    fn send<'e>(
        self: pin::Pin<&mut Self>,
        app_state: &mut Self::Conn,
        mut conn: Ctx<'e, '_, 'd, ID, W, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let limits = self.as_ref().get_ref().limits;
        let mut this = self.project();
        let service = this.app;
        let fault = this.fault;
        let id = conn.id();
        let parent = conn.wake_target();
        let work = conn.work();
        let scope = owner::Scope::Exact(owner::Owner::from(id));
        let tasks = Runtime::has_work(this.router.as_ref(), scope);
        let now = driver.driver_ref().clock().now();
        let result = 'egress: {
            let state = &mut *app_state;
            if A::ENABLED {
                state.http.book.responses.wake_egress();
                A::released(&mut state.app);
            }
            let input = state.carrier.ingress().has_event() || state.carrier.ingress().is_blocked();
            let mut mode =
                state::Projection::new(this.mode, &mut state.http.deadlines, now, this.deadlines);
            let book = &mut state.http.book;
            let connection = &mut state.carrier;
            let mut run = Drive {
                router: this.router.as_mut(),
                tasks: this.tasks,
                conn: id,
                parent,
                index: &mut state.http.task_index,
                state: book,
                limits,
                mode: &mut mode,
            };
            let due = expiry::apply(
                run.mode.poll_due(),
                run.router.as_mut(),
                run.tasks,
                id,
                run.index,
                run.state,
                connection,
                run.mode,
            );
            if matches!(due, Deadline::Ready) {
                if A::ENABLED {
                    let turn = semantic::Turn::new(id, work, parent, driver);
                    let progress = match (input::Read {
                        app: &mut *service,
                        state: &mut state.app,
                        connection,
                        http: &mut run,
                        turn,
                        egress: schedule::Egress::Unchanged,
                        report: &mut *fault,
                    }).drain(false) {
                        Ok(progress) => progress,
                        Err(error) => break 'egress Err(error),
                    };
                    if progress.is_exhausted() {
                        parent.wake();
                    }
                }
                let local = <R::Head as request::Head<'d>>::Start::has_local(run.state, connection);
                let egress = if A::ENABLED {
                    schedule::Egress::Unchanged
                } else {
                    schedule::Egress::Released
                };
                match (local, tasks, input) {
                    (false, false, false) => run.state.pump::<false, _, _, _, A>(
                        connection, run.router.as_mut(),
                        run.tasks,
                        run.index,
                        id,
                        limits,
                        egress,
                        work,
                        run.mode,
                        fault,
                    ),
                    _ => run.state.pump::<true, _, _, _, A>(
                        connection, run.router.as_mut(),
                        run.tasks,
                        run.index,
                        id,
                        limits,
                        egress,
                        work,
                        run.mode,
                        fault,
                    ),
                };
            }
            book::wakes::<ID, R, A>(run.state, connection, parent, &mut state.app);
            let local = <R::Head as request::Head<'d>>::Start::has_local(run.state, connection);
            let active = connection.ingress().has_event() || connection.ingress().is_blocked()
                || run.state.responses.has_runnable();
            let wake = local || input || active;
            let (change, error) = mode.finish();
            Ok((wake, due, change, error))
        };
        let (wake, due, change, error) = match result {
            Ok(result) => result,
            Err(cause) => {
                Self::finish_transport(app_state, &mut conn, driver, cause, this.mode, fault);
                return;
            }
        };
        if A::ENABLED || matches!(change, timers::Change::Changed) {
            let next = Self::deadline(
                this.deadlines,
                &mut *app_state,
                A::ENABLED.then_some(&*service),
            );
            let arm = state::try_sync(next, &mut conn);
            if matches!(
                Self::arm_transport(app_state, &mut conn, driver, arm, this.mode, fault),
                Sync::Finished
            ) {
                return;
            }
        }
        let error = match (error, due) {
            (Some(error), _) => Some(conn::Error::Deadline(error)),
            (None, Deadline::Critical) => Some(conn::Error::CriticalDeadline),
            _ => None,
        };
        if let Some(error) = error {
            Self::finish_transport(app_state, &mut conn, driver, error.into(), this.mode, fault);
            return;
        }
        let drain = {
            let state = &mut *app_state;
            state.finish_drain(A::activity(&state.app))
        };
        if !app_state.carrier.output().is_empty() || matches!(drain, handler::Drain::Complete) {
            Self::flush_transport(app_state, &mut conn, driver, None, this.mode, fault);
        }
        if matches!(due, Deadline::Expired) {
            if A::ENABLED || wake {
                parent.wake();
            }
            return;
        }
        if tasks {
            Runtime::wake(this.router.as_mut(), scope);
        }
        if wake || matches!(due, Deadline::Wake) {
            parent.wake();
        }
    }
}
