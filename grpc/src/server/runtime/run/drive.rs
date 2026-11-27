use std::ops::ControlFlow;

use crate::{
    message,
    protocol::{request, section},
    server::{
        Bank, call, calls, egress,
        runtime::{
            Connection,
            state::{self, Store, Timing as _, active, lanes, storage::Storage as _},
        },
        service::{
            self,
            handler::{OutputState, Production},
            timers,
        },
    },
};
use dope::core::driver::schedule::clock;
use o3::buffer::resident::bound;
use sark_core::{
    decode,
    manifold::{
        schedule,
        server::{self, Connection as _, drain, timing},
        stream::{Boundary, Message as _, Section},
    },
};
use sark_h2::{
    conn::event,
    server::{
        app,
        task::service::{Retention, Select},
    },
    stream::Key,
};
use sark_http::field::metadata::section::state::{RetainedHead, Selected as SelectedHead};

pub trait Mode<'d>: state::Timing<'d> {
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

    fn due<'r>(now: clock::Moment<'d>, times: &mut Self::State<'r, 'd>) -> Option<Key>;

    fn output<'a, 'r: 'a>(
        now: clock::Moment<'d>,
        entry: active::Entry<'r>,
        times: &'a mut Self::State<'r, 'd>,
    ) -> timers::Output<'a, 'r, 'd, Self>
    where
        'd: 'a;
}

impl<'d> Mode<'d> for timers::Off {
    fn due<'r>(_: clock::Moment<'d>, _: &mut Self::State<'r, 'd>) -> Option<Key> {
        None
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
    fn due<'r>(now: clock::Moment<'d>, times: &mut Self::State<'r, 'd>) -> Option<Key> {
        Some(times.pop(now)?.key())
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

pub struct Scan {
    next: lanes::Kind,
    remaining: usize,
}

impl Scan {
    pub fn new<'r, 'd, O, B: Business<'r, 'd, O>>(next: lanes::Kind) -> Self {
        Self {
            next,
            remaining: if B::TASKS { 4 } else { 3 },
        }
    }

    pub(in crate::server::runtime) fn next<
        'r,
        'd,
        O,
        T,
        M: Mode<'d>,
        E: event::Evidence,
        B: Business<'r, 'd, O>,
    >(
        &mut self,
        state: &Store<'r, 'd, T, M>,
        active: &active::Signals,
        now: clock::Moment<'d>,
        conn: &mut Connection<'d, E>,
    ) -> Option<lanes::Kind<B::Completion>> {
        while self.remaining != 0 {
            self.remaining -= 1;
            let plane = self.next;
            self.next = plane.next(B::TASKS, B::COMPLETION.is_some());
            match plane {
                lanes::Kind::Protocol if conn.has_event() => return Some(lanes::Kind::Protocol),
                lanes::Kind::Semantic if active.has_semantic() => {
                    return Some(lanes::Kind::Semantic);
                }
                lanes::Kind::Output
                    if B::COMPLETION.is_none()
                        && M::has_output(
                            now,
                            &state.io.output_deadlines,
                            active,
                            state.io.work.waiting,
                            state.io.work.retries,
                        ) =>
                {
                    return Some(lanes::Kind::Output);
                }
                lanes::Kind::Completion(()) if active.has_output() => {
                    if let Some(proof) = B::COMPLETION {
                        return Some(lanes::Kind::Completion(proof));
                    }
                }
                lanes::Kind::Task if B::TASKS => return Some(lanes::Kind::Task),
                _ => {}
            }
        }
        None
    }
}

pub trait RequestResult {
    fn is_pending(&self) -> bool;
    fn production(self) -> Production;
}

impl RequestResult for Production {
    fn is_pending(&self) -> bool {
        false
    }
    fn production(self) -> Production {
        self
    }
}

impl RequestResult for core::task::Poll<()> {
    fn is_pending(&self) -> bool {
        core::task::Poll::is_pending(self)
    }
    fn production(self) -> Production {
        Production::Idle
    }
}

pub trait Business<'r, 'd, O> {
    type Call;
    type Timer: Mode<'d>;
    type Storage: state::storage::Storage<'r, 'd, Self::Call, Self::Timer>;
    type Request: RequestResult;
    type Completion: Copy;
    const BUFFERED: bool;
    const TASKS: bool;
    const COMPLETION: Option<Self::Completion>;

    fn start(
        &mut self,
        turn: &mut app::Turn<'_, '_, 'd, O>,
        head: request::Head,
        start: super::Start<'_, 'r, '_, 'd, Self::Call>,
    );

    fn request(
        &mut self,
        turn: &mut app::Turn<'_, '_, 'd, O>,
        entry: active::Entry<'r>,
        call: &mut Self::Call,
        input: service::Request<'_, 'd>,
        reply: &mut service::Response<'_>,
    ) -> Self::Request;

    fn frame(
        &mut self,
        _: &mut Self::Call,
        _: message::Frame<'d>,
        reply: &mut service::Response<'_>,
    ) {
        reply.finish_with(crate::Status::from_code(crate::Code::Internal));
    }

    fn trailers(
        &mut self,
        _: &mut Self::Call,
        _: crate::metadata::Decoded,
        reply: &mut service::Response<'_>,
    ) {
        reply.finish_with(crate::Status::from_code(crate::Code::Internal));
    }

    fn produce(
        &mut self,
        _: &mut Self::Call,
        _: &mut timers::Output<'_, 'r, 'd, Self::Timer>,
        reply: &mut service::Response<'_>,
    ) -> OutputState {
        reply.finish_with(crate::Status::from_code(crate::Code::Internal));
        OutputState::Complete
    }

    fn completed(
        &mut self,
        proof: Self::Completion,
        call: &mut Self::Call,
        reply: &mut service::Response<'_>,
    );

    fn cancel(&mut self, _: &mut Self::Call) {}
    fn has_tasks(&self, _: O) -> bool {
        false
    }
    fn poll_tasks(&mut self, _: &mut app::Turn<'_, '_, 'd, O>) -> drain::Progress {
        drain::Progress::default()
    }
    fn completion_released(&mut self) {}
}

pub struct Application<'r, B> {
    business: B,
    bank: &'r Bank,
}

type Root<'a, 'r, 'd, B, O> =
    super::Root<'a, 'r, 'd, <B as Business<'r, 'd, O>>::Call, <B as Business<'r, 'd, O>>::Timer>;
type Selected<'a, 'r, 'd, B, O> = super::Selected<
    'a,
    'r,
    'd,
    <B as Business<'r, 'd, O>>::Call,
    <B as Business<'r, 'd, O>>::Timer,
>;
type Context<'a, 'r, 'd, B, O> =
    super::Context<'a, 'r, 'd, <B as Business<'r, 'd, O>>::Call, <B as Business<'r, 'd, O>>::Timer>;

impl<'r, B> Application<'r, B> {
    pub const fn new(business: B, bank: &'r Bank) -> Self {
        Self { business, bank }
    }

    fn fail<'a, 'd, O, E, R>(
        &mut self,
        mut selected: Selected<'a, 'r, 'd, B, O>,
        conn: &mut Connection<'d, E>,
        status: crate::Status,
        owner: O,
        report: &mut R,
    ) -> Option<Selected<'a, 'r, 'd, B, O>>
    where
        B: Business<'r, 'd, O>,
        O: Copy,
        E: event::Evidence,
        R: app::Diagnostic<super::Failure, O>,
    {
        if let Some(call) = selected.handler() {
            self.business.cancel(call);
        }
        selected.fail(conn, status, owner, report)
    }

    fn finish<'d, O, E: event::Evidence>(
        &mut self,
        mut context: Context<'_, 'r, 'd, B, O>,
        conn: &mut Connection<'d, E>,
    ) where
        B: Business<'r, 'd, O>,
    {
        context.cancel_timer();
        self.business.cancel(context.handler());
        if context.finish().is_err() {
            conn.fail();
        }
    }

    fn initial<'d, O, E, R>(
        &mut self,
        root: &mut Root<'_, 'r, 'd, B, O>,
        conn: &mut Connection<'d, E>,
        now: clock::Moment<'d>,
        key: Key,
        boundary: Boundary,
        raw: section::Owner,
        turn: &mut app::Turn<'_, '_, 'd, O>,
        report: &mut R,
    ) -> Result<(), active::Error>
    where
        B: Business<'r, 'd, O>,
        O: Copy,
        E: event::Evidence,
        R: app::Diagnostic<super::Failure, O>,
    {
        let owner = turn.owner();
        let entry = root.active.try_entry(key)?;
        let head = request::Head::from_owner(raw);
        let used = root.store.calls.len();
        let capacity = root.store.calls.capacity();
        let full = used >= capacity;
        let selected = match root.store.calls.select(key) {
            Ok(selected) => selected,
            Err(schedule::Insert::Occupied { .. }) => {
                conn.reset(key, sark_core::manifold::client::event::Reset::Internal);
                return Ok(());
            }
            Err(schedule::Insert::Excluded { .. } | schedule::Insert::Full { .. }) => {
                conn.reset(key, sark_core::manifold::client::event::Reset::Internal);
                let error = if full {
                    calls::Reserve::Capacity(calls::capacity::Error::new(used, capacity))
                } else {
                    calls::Reserve::Occupied
                };
                report.diagnostic(
                    owner,
                    super::Failure::from_output(
                        key,
                        egress::Error::Fault(super::Fault::Response(error.into())),
                    ),
                );
                return Ok(());
            }
        };
        let io = &mut root.store.io;
        let mut vacant = match selected {
            ControlFlow::Break(slot) => {
                let status = match head {
                    Err(status) => status,
                    Ok(_) if full => {
                        calls::Reserve::Capacity(calls::capacity::Error::new(used, capacity)).into()
                    }
                    Ok(_) => calls::Reserve::Occupied.into(),
                };
                drop(self.fail(super::Selected::new(slot, io), conn, status, owner, report));
                return Ok(());
            }
            ControlFlow::Continue(vacant) => vacant,
        };
        call::State::prepare(&mut vacant, entry);
        let head = match head {
            Ok(head) => head,
            Err(status) => {
                let slot = unsafe { vacant.assume_init(None) };
                drop(self.fail(super::Selected::new(slot, io), conn, status, owner, report));
                return Ok(());
            }
        };
        let deadline = match head.timeout() {
            Some(timeout) => match o3::base::time::Positive::try_new(timeout) {
                Ok(timeout) => state::try_deadline(
                    &mut io.call_deadlines,
                    io.deadline_capacity,
                    key,
                    now,
                    timeout,
                ),
                Err(_) => Err(crate::Status::from_code(crate::Code::DeadlineExceeded)),
            },
            None => Ok(()),
        };
        if let Err(status) = deadline {
            let slot = unsafe { vacant.assume_init(None) };
            if let Some(mut selected) =
                self.fail(super::Selected::new(slot, io), conn, status, owner, report)
            {
                selected.end(boundary);
            }
            return Ok(());
        }
        let mut response = std::mem::MaybeUninit::uninit();
        // SAFETY: this vacancy and the split I/O owner retain the same fixed output row.
        let mut reply = unsafe {
            service::Response::new::<false, _>(
                o3::mem::slot::Vacant::new(&mut response),
                &mut io.egress,
                key,
            )
        };
        // SAFETY: prepare initialized this original State; the vacancy still owns it.
        let record = unsafe { vacant.as_mut_ptr().as_mut() };
        self.business.start(
            turn,
            head,
            super::Start {
                record: &mut *record,
                reply: reply.get_mut(),
                limit: self.bank.limits.bytes(),
            },
        );
        let done = reply.is_finished();
        let work = service::Response::commit(reply, service::Lifecycle::Keep);
        let Some(production) = record.production() else {
            let slot = unsafe { vacant.assume_init(None) };
            let mut selected = super::Selected::new(slot, io);
            match work {
                Ok(work) => selected.activate(work),
                Err(status) => {
                    drop(self.fail(selected, conn, status, owner, report));
                }
            }
            return Ok(());
        };
        let mut selected = match work {
            // SAFETY: prepare and Start::finish initialized this original State.
            Ok(work) => super::Selected::new(unsafe { vacant.assume_init(work) }, io),
            Err(status) => {
                // SAFETY: the complete call and input remain owned by this exact vacancy.
                let selected = super::Selected::new(unsafe { vacant.assume_init(None) }, io);
                if let Some(mut selected) = self.fail(selected, conn, status, owner, report) {
                    selected.end(boundary);
                }
                return Ok(());
            }
        };
        if done {
            match selected.context() {
                Ok(context) => self.finish::<O, E>(context, conn),
                Err(_) => conn.fail(),
            }
        } else if matches!(production, Production::Ready) {
            selected.wake_output();
        }
        selected.end(boundary);
        Ok(())
    }

    fn semantic<'d, O, E: event::Evidence>(
        &mut self,
        selected: &mut Selected<'_, 'r, 'd, B, O>,
        conn: &mut Connection<'d, E>,
        turn: &mut app::Turn<'_, '_, 'd, O>,
    ) -> Result<(), crate::Status>
    where
        B: Business<'r, 'd, O>,
    {
        let mut context = selected.context()?;
        let entry = context.entry();
        let production = context.production();
        let (call, mut input) = context.incoming()?;
        let step = input.step(self.bank.limits.input().messages())?;
        match step {
            super::Input::Frame(frame) => {
                let bytes = frame.len() + message::HEADER_LEN;
                let mut response = std::mem::MaybeUninit::uninit();
                // SAFETY: this input loan retains the same admitted output row.
                let mut reply = unsafe {
                    service::Response::new::<false, _>(
                        o3::mem::slot::Vacant::new(&mut response),
                        &mut input.io.egress,
                        entry.key(),
                    )
                };
                self.business.frame(call, frame, reply.get_mut());
                let done = reply.is_finished();
                let work = service::Response::commit(reply, service::Lifecycle::Keep)?;
                let released = input.release_live(bytes);
                let rearm = !B::TASKS && released.is_ok() && !done && input.pending();
                drop(input);
                if done && released.is_ok() {
                    self.finish::<O, E>(context, conn);
                } else {
                    drop(context);
                }
                selected.activate(work);
                released?;
                if !done && matches!(production, Production::Ready) {
                    selected.wake_output();
                }
                if rearm {
                    selected.wake_input();
                }
                Ok(())
            }
            super::Input::Complete => {
                input.release()?;
                let (head, trailers) = (input.head(), input.take_trailers());
                drop(input);
                let mut response = std::mem::MaybeUninit::uninit();
                let (next, result) = match head {
                    Some(head) => {
                        use o3::depot::raw::Project as _;
                        let call = &mut context.live.get_mut().handler;
                        // SAFETY: this active loan retains the same admitted buffered row.
                        let mut lane = unsafe {
                            (&mut context.io.input.messages)
                                .project(sark_core::manifold::raw::Key::slot(entry.key()))
                        };
                        // SAFETY: this active loan retains the same admitted output row.
                        let mut reply = unsafe {
                            service::Response::new::<true, _>(
                                o3::mem::slot::Vacant::new(&mut response),
                                &mut context.io.egress,
                                entry.key(),
                            )
                        };
                        let request = service::Request {
                            stream_id: entry.key().id(),
                            head,
                            messages: service::messages::Messages::new(lane.borrow_mut()),
                            trailers,
                        };
                        let next =
                            self.business
                                .request(turn, entry, call, request, reply.get_mut());
                        lane.clear();
                        drop(lane);
                        if next.is_pending() {
                            drop(reply);
                            context.live.get_mut().input = None;
                            return Ok(());
                        }
                        let next = next.production();
                        let life = match next {
                            Production::Idle => service::Lifecycle::Keep,
                            Production::Ready => service::Lifecycle::Open,
                        };
                        (next, service::Response::commit(reply, life))
                    }
                    None => {
                        let call = &mut context.live.get_mut().handler;
                        // SAFETY: this active loan retains the same admitted output row.
                        let mut reply = unsafe {
                            service::Response::new::<false, _>(
                                o3::mem::slot::Vacant::new(&mut response),
                                &mut context.io.egress,
                                entry.key(),
                            )
                        };
                        self.business.trailers(call, trailers, reply.get_mut());
                        let next = match (production, reply.is_finished()) {
                            (_, true) => Production::Idle,
                            (Production::Ready, false) => Production::Ready,
                            (Production::Idle, false) => {
                                reply.get_mut().finish_with(crate::Status::ok());
                                Production::Idle
                            }
                        };
                        (
                            next,
                            service::Response::commit(reply, service::Lifecycle::Keep),
                        )
                    }
                };
                context.end_input();
                let work = result?;
                match next {
                    Production::Ready => {
                        context.producing();
                        drop(context);
                    }
                    Production::Idle => self.finish::<O, E>(context, conn),
                }
                selected.activate(work);
                if matches!(next, Production::Ready) {
                    selected.wake_output();
                }
                Ok(())
            }
            super::Input::Pending => {
                drop(input);
                drop(context);
                selected.wake_input();
                Ok(())
            }
            super::Input::Incomplete => Err(message::Error::Incomplete.into()),
            super::Input::Idle => Ok(()),
        }
    }

    fn producing<'d, O, E: event::Evidence>(
        &mut self,
        selected: &mut Selected<'_, 'r, 'd, B, O>,
        conn: &mut Connection<'d, E>,
        now: clock::Moment<'d>,
    ) -> Result<(), crate::Status>
    where
        B: Business<'r, 'd, O>,
    {
        let mut context = selected.context()?;
        let mut response = std::mem::MaybeUninit::uninit();
        // SAFETY: the original occupied call retains this exact output row.
        let mut reply = unsafe {
            service::Response::new::<false, _>(
                o3::mem::slot::Vacant::new(&mut response),
                &mut context.io.egress,
                context.entry.key(),
            )
        };
        let mut timer = B::Timer::output(now, context.entry, &mut context.io.output_deadlines);
        let phase = self
            .business
            .produce(
                &mut context.live.get_mut().handler,
                &mut timer,
                reply.get_mut(),
            )
            .resolve(reply.get_mut())?;
        let work = service::Response::commit(reply, service::Lifecycle::Keep)?;
        drop(timer);
        match phase {
            OutputState::Produced | OutputState::Blocked => {
                context.cancel_output_timer();
                drop(context);
            }
            OutputState::Complete => self.finish::<O, E>(context, conn),
            OutputState::Pending => drop(context),
        }
        selected.activate(work);
        match phase {
            OutputState::Produced => selected.wake_output(),
            OutputState::Blocked => selected.block_output(),
            OutputState::Pending | OutputState::Complete => {}
        }
        Ok(())
    }

    fn completed<'d, O, E: event::Evidence>(
        &mut self,
        proof: B::Completion,
        selected: &mut Selected<'_, 'r, 'd, B, O>,
        conn: &mut Connection<'d, E>,
    ) -> Result<(), crate::Status>
    where
        B: Business<'r, 'd, O>,
    {
        let mut context = selected.context()?;
        let mut response = std::mem::MaybeUninit::uninit();
        // SAFETY: the original occupied call retains this exact output row.
        let mut reply = unsafe {
            service::Response::new::<true, _>(
                o3::mem::slot::Vacant::new(&mut response),
                &mut context.io.egress,
                context.entry.key(),
            )
        };
        self.business
            .completed(proof, &mut context.live.get_mut().handler, reply.get_mut());
        let work = service::Response::commit(reply, service::Lifecycle::Keep)?;
        self.finish::<O, E>(context, conn);
        selected.activate(work);
        Ok(())
    }

    fn egress<'d, O, E, X, R>(
        &mut self,
        root: &mut Root<'_, 'r, 'd, B, O>,
        conn: &mut Connection<'d, E>,
        owner: O,
        released: bool,
        http: &mut X,
        report: &mut R,
    ) -> bool
    where
        B: Business<'r, 'd, O>,
        O: Copy + Eq + 'd,
        E: event::Evidence,
        X: app::Exchange<'d, Self, E, O>,
        R: app::Diagnostic<super::Failure, O>,
    {
        while let Some(wake) = conn.poll_wake() {
            http.wake(wake);
            root.store.calls.wake(wake);
        }
        if released {
            root.store.calls.wake_egress();
        }
        let state::Store { calls, io } = &mut *root.store;
        let mut round = calls.round::<false>();
        let mut driver = egress::driver::Driver {
            owner,
            report,
            connection: conn,
            store: &mut io.egress,
            released: egress::Release::default(),
        };
        while let Some((mut slot, advance)) = round.next() {
            let class = advance.class();
            let stream = slot.key();
            let turn = 'turn: {
                // SAFETY: this original round retains the admitted fixed output row.
                let result = match class {
                    schedule::WorkClass::Control => unsafe {
                        driver.store.control(
                            stream,
                            driver.connection,
                            &mut driver.released.prepared,
                        )
                    },
                    schedule::WorkClass::Data => unsafe {
                        driver
                            .store
                            .data(stream, driver.connection, &mut driver.released.output)
                    },
                };
                let pending = match result {
                    Ok(
                        step @ (schedule::DataTurn::Progress(_) | schedule::DataTurn::Blocked(_)),
                    ) => {
                        break 'turn schedule::ControlTurn::from_step(step, class).apply(slot);
                    }
                    // SAFETY: the selected call retains this same output row.
                    Ok(schedule::DataTurn::Idle) => {
                        if unsafe { driver.store.has_pending(stream) } || !slot.get_mut().is_done()
                        {
                            break 'turn schedule::ControlTurn::from_step(
                                schedule::DataTurn::Idle,
                                class,
                            )
                            .apply(slot);
                        }
                        Ok(())
                    }
                    Ok(schedule::DataTurn::Complete) => {
                        // SAFETY: the selected call retains this exact output row.
                        let result = unsafe { driver.remove(stream) };
                        if result.is_ok() && !slot.get_mut().is_done() {
                            break 'turn schedule::ControlTurn::from_step(
                                schedule::DataTurn::Idle,
                                class,
                            )
                            .apply(slot);
                        }
                        result
                    }
                    Err(error) => {
                        // SAFETY: the failed write still belongs to this admitted row.
                        let result = unsafe { driver.remove(stream) };
                        driver.terminal(stream, error);
                        result
                    }
                };
                if let Err(fault) = pending {
                    driver.connection.fail();
                    driver.terminal(stream, fault.into());
                    break 'turn schedule::ControlTurn::from_step(schedule::DataTurn::Idle, class)
                        .apply(slot);
                }
                let record = slot.get_mut();
                let entry = record.entry;
                if let Some(book) = &mut io.call_deadlines {
                    use sark_core::deadline::Book as _;
                    book.cancel(entry.key());
                }
                B::Timer::cancel(&mut io.output_deadlines, entry);
                let released = match record.active() {
                    Some(call) => {
                        self.business.cancel(&mut call.handler);
                        // SAFETY: this original active call retains the admitted input row.
                        unsafe { io.input.release(stream, call) }
                    }
                    None => Ok(()),
                };
                match released {
                    Ok(()) => schedule::ControlTurn::from_step(schedule::DataTurn::Complete, class)
                        .apply(slot),
                    Err(error) => {
                        driver.connection.fail();
                        driver.terminal(stream, super::Fault::Response(error.status()).into());
                        schedule::ControlTurn::from_step(schedule::DataTurn::Idle, class)
                            .apply(slot)
                    }
                }
            };
            advance.record(turn);
        }
        let (calls, _) = round.finish();
        if driver.released.prepared {
            calls.wake_egress();
        }
        if driver.released.output {
            io.work.retries = calls.capacity();
        }
        root.active
            .blocked(io.work.waiting, io.work.retries)
            .is_some()
    }
}

impl<'r, 'd, B> app::Spec<'d> for Application<'r, B> {
    type Failure = super::Failure;
    type Fields = section::Plan;
    type Egress = bound::Unbounded;
    fn layout(&self) -> app::Layout {
        self.bank.limits.layout()
    }
}

impl<B> Retention for Application<'_, B> {
    type Retention = o3::buffer::hold::limits::Bound;
    fn try_retention(&self) -> Result<Self::Retention, o3::buffer::hold::limits::Error> {
        super::INGRESS_RETENTION.try_limit(self.bank.limits.layout().bytes())
    }
    fn retention(admitted: &Self::Retention) -> Self::Retention {
        *admitted
    }
}

impl<'r, 'd, B, R: decode::Full<'d>> Select<'d, R> for Application<'r, B> {
    const ENABLED: bool = true;
    fn try_head(
        router: &R,
        head: RetainedHead<section::Owner, SelectedHead<section::Plan>>,
    ) -> Result<R::Head, decode::HeadError<R::Cause>> {
        decode::Full::try_prefixed(router, head)
    }
}

impl<'r, 'd, O, B, E> app::Application<'d, E, O> for Application<'r, B>
where
    B: Business<'r, 'd, O>,
    O: Copy + Eq + 'd,
    E: event::Evidence,
{
    type State = state::State<'r, B::Storage>;
    type Timing = timing::On;
    type Build = state::Error;

    fn state(&self, capacity: app::Capacity) -> Result<Self::State, Self::Build> {
        Self::State::try_new(self.bank, capacity, B::BUFFERED)
    }

    fn drive<X: app::Exchange<'d, Self, E, O>, R: app::Diagnostic<super::Failure, O>>(
        &mut self,
        state: &mut Self::State,
        conn: &mut Connection<'d, E>,
        turn: &mut app::Turn<'_, '_, 'd, O>,
        egress: schedule::Egress,
        http: &mut X,
        report: &mut R,
    ) -> Result<drain::Progress, app::Error<super::Failure>> {
        if matches!(egress, schedule::Egress::Released) {
            state.released();
        }
        let now = turn.driver().driver_ref().clock().now();
        let owner = turn.owner();
        let work = turn.work();
        let wake = turn.wake();
        let mut events = drain::Events::new(work);
        let active = state.active.get();
        let root = match state.storage.entry() {
            ControlFlow::Continue(store) => Some(super::Root { store, active }),
            ControlFlow::Break((storage, capacity)) => 'cold: {
                while conn.has_event() {
                    let Some((event, _)) = http
                        .next::<(), _>(conn, &mut events, None, report)
                        .map_err(app::Error::Connection)?
                    else {
                        break;
                    };
                    match event {
                        server::Event::Head {
                            message,
                            head,
                            section: Section::Initial,
                        } if !X::HTTP || super::is_grpc(head.fields()) => {
                            let key = message.key();
                            http.claim(key);
                            let store =
                                state::Store::try_new(&self.bank.limits, capacity, B::BUFFERED)
                                    .map_err(super::Failure::Build)
                                    .map_err(app::Error::Application)?;
                            let store = storage.insert(store);
                            store.io.work.plane = lanes::Kind::Semantic;
                            let mut root = super::Root { store, active };
                            self.initial(
                                &mut root,
                                conn,
                                now,
                                key,
                                message.boundary(),
                                head.into_parts().0,
                                turn,
                                report,
                            )
                            .map_err(super::Failure::Readiness)
                            .map_err(app::Error::Application)?;
                            break 'cold Some(root);
                        }
                        event => http
                            .event(conn, event, report)
                            .map_err(app::Error::Connection)?,
                    }
                }
                None
            }
        };
        let mut tasks = drain::Progress::default();
        let rearm = if let Some(mut root) = root {
            'work: {
                while root.due(now) {
                    let Some(_permit) = events.permit() else {
                        break 'work;
                    };
                    if let Some(selected) = root.expire(now, conn) {
                        drop(self.fail(
                            selected,
                            conn,
                            crate::Status::from_code(crate::Code::DeadlineExceeded),
                            owner,
                            report,
                        ));
                    }
                }
                loop {
                    if root.released() {
                        self.egress(&mut root, conn, owner, true, http, report);
                    }
                    let mut scan = root.scan::<O, B>();
                    let plane = loop {
                        let Some(plane) = root.next::<O, B, _>(&mut scan, now, conn) else {
                            break None;
                        };
                        if matches!(plane, lanes::Kind::Task) && !self.business.has_tasks(owner) {
                            continue;
                        }
                        root.select::<O, B>(plane);
                        break Some(plane);
                    };
                    match plane {
                        Some(lanes::Kind::Protocol) => {
                            let Some((event, slot)) = http
                                .next(conn, &mut events, Some(&mut root.store.calls), report)
                                .map_err(app::Error::Connection)?
                            else {
                                break;
                            };
                            if let Some(slot) = slot {
                                let mut selected = super::Selected::new(slot, &mut root.store.io);
                                let result = match event {
                                    server::Event::Head { head, message, .. } => {
                                        selected.trailers(head.into_parts().0, message.boundary())
                                    }
                                    server::Event::Data { message, data } => selected.data(
                                        data,
                                        message.boundary(),
                                        self.bank.limits.input(),
                                    ),
                                    server::Event::Reset { retired, .. } => {
                                        if let Some(write) = retired {
                                            http.retired(write);
                                        }
                                        if let Some(call) = selected.handler() {
                                            self.business.cancel(call);
                                        }
                                        selected.discard(conn);
                                        continue;
                                    }
                                    server::Event::Control
                                    | server::Event::Established
                                    | server::Event::Retired(_) => Ok(()),
                                };
                                if let Err(status) = result {
                                    drop(self.fail(selected, conn, status, owner, report));
                                }
                            } else {
                                match event {
                                    server::Event::Head {
                                        message,
                                        head,
                                        section: Section::Initial,
                                    } if !X::HTTP || super::is_grpc(head.fields()) => {
                                        let key = message.key();
                                        http.claim(key);
                                        self.initial(
                                            &mut root,
                                            conn,
                                            now,
                                            key,
                                            message.boundary(),
                                            head.into_parts().0,
                                            turn,
                                            report,
                                        )
                                        .map_err(super::Failure::Readiness)
                                        .map_err(app::Error::Application)?;
                                    }
                                    event => http
                                        .event(conn, event, report)
                                        .map_err(app::Error::Connection)?,
                                }
                            }
                        }
                        Some(lanes::Kind::Semantic) => {
                            let Some(_permit) = events.permit() else {
                                break;
                            };
                            let Ok(mut selected) = root.ready::<0>() else {
                                conn.fail();
                                break;
                            };
                            if let Err(status) = self.semantic(&mut selected, conn, turn) {
                                drop(self.fail(selected, conn, status, owner, report));
                            }
                        }
                        Some(lanes::Kind::Output) => {
                            let Some(_permit) = events.permit() else {
                                break;
                            };
                            let Ok(mut selected) = root.producing(now) else {
                                conn.fail();
                                break;
                            };
                            if let Err(status) = self.producing::<O, E>(&mut selected, conn, now) {
                                drop(self.fail(selected, conn, status, owner, report));
                            }
                        }
                        Some(lanes::Kind::Completion(proof)) => {
                            let Some(_permit) = events.permit() else {
                                break;
                            };
                            let Ok(mut selected) = root.ready::<1>() else {
                                conn.fail();
                                break;
                            };
                            if let Err(status) = self.completed::<O, E>(proof, &mut selected, conn)
                            {
                                drop(self.fail(selected, conn, status, owner, report));
                            }
                            self.business.completion_released();
                        }
                        Some(lanes::Kind::Task) => {
                            tasks = self.business.poll_tasks(turn);
                            self.egress(&mut root, conn, owner, false, http, report);
                            break;
                        }
                        None => {
                            if !self.egress(&mut root, conn, owner, false, http, report) {
                                break;
                            }
                        }
                    }
                }
            }
            root.pending::<O, B, _>(now, conn)
        } else {
            let pending = conn.has_event();
            if !pending {
                while let Some(wake) = conn.poll_wake() {
                    http.wake(wake);
                }
            }
            pending
        };
        if self.business.has_tasks(owner) {
            tasks.exhaust();
        }
        let mut progress = events.finish();
        progress.merge(tasks);
        if rearm && !progress.is_exhausted() {
            wake.wake();
        }
        Ok(progress)
    }

    fn close(&mut self, state: &mut Self::State, conn: &mut Connection<'d, E>, _: O) {
        if let ControlFlow::Continue(store) = state.storage.entry() {
            let mut root = super::Root {
                store,
                active: state.active.get(),
            };
            if B::TASKS || B::Timer::timers(&mut root.store.io.output_deadlines).is_some() {
                for index in 0..root.capacity() {
                    let Some(mut selected) = root.call(index) else {
                        continue;
                    };
                    if let Some(call) = selected.handler() {
                        self.business.cancel(call);
                    }
                    selected.cancel_output_timer();
                }
            }
            root.close(conn);
        }
    }

    fn wake(state: &mut Self::State, wake: schedule::Wake<Key>) -> bool {
        state.wake(wake)
    }
    fn released(state: &mut Self::State) {
        state.released();
    }
    fn activity(state: &Self::State) -> schedule::Quiescence {
        state.activity()
    }
}

impl<'r, 'd, O, B, E> app::Timed<'d, E, O> for Application<'r, B>
where
    B: Business<'r, 'd, O>,
    O: Copy + Eq + 'd,
    E: event::Evidence,
{
    fn deadline(&self, state: &Self::State) -> Option<clock::Deadline<'d>> {
        state.deadline()
    }
}
