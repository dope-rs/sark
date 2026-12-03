use crate::{
    conn::{
        Error, event,
        machine::{self, ready, streams},
        outputs::headers::Encoded,
    },
    frame::numbers::{self, ErrorCode},
    server::{
        self,
        app::{Diagnostic, Response, respond},
        payload, response,
        state::Projection,
        task::timers::Transitions,
        task::{identify, registry, response::Deadline, timers, works},
    },
    stream,
};
use core::{convert::Infallible, ops::ControlFlow};
use dope::core::executor::task::storage::fixed;
use dope::core::executor::task::storage::fixed::schedule::ready::owned;
use dope::core::{
    BranchError,
    driver::{
        Local,
        route::Identity,
        schedule::{
            app::{self, Work, step::Flow},
            clock::timer::Timer,
            ready::{Target, task::owner},
        },
    },
    executor::task::{
        Fiber, Stream,
        context::{self, Context, wake},
        storage::{
            Scope,
            fixed::schedule::{self, queue, result},
        },
    },
};
use dope::manifold::network::listener::conn;
use o3::{
    alloc,
    buffer::{
        hold,
        resident::{self, bound},
        storage::Shared,
    },
    depot::{
        self, array::Index, capacity, index::Initialized, map::direct, queue::indexed::lanes::entry,
    },
    mem::{Lease, Return, lease, slot},
};
use o3::{base::num::Epoch, depot::arena::slab::external};
use sark_core::{
    body::{self, admit, credit, flow},
    deadline::timeline::Transition,
    decode::incoming,
    duplex::{self, input},
    life::{self, audit, exchange, mode, owners},
    manifold::{
        self,
        schedule::{
            ControlTurn, DataTurn, Entry, Insert, Occupied, Records, Report, Runtime, Vacancy,
            WorkClass,
        },
        server::drain::{Events, Progress},
        stream::Boundary,
        task::{
            self, Body,
            response::{State, StreamSlot},
        },
    },
    request,
    route::{self, guard},
};
use sark_http::{
    field::{
        self,
        metadata::section::{self, rules, state, storage},
    },
    method::Method,
    owner::{Change, Effect, cause},
    payload::response::{dispatch, dispatch::chunk::Chunk, status::Code},
    request::{Id, Seq},
};
use std::{
    borrow::{Borrow, BorrowMut},
    fmt::Debug,
    marker::PhantomData,
    mem::{self, offset_of},
    num::NonZero,
    pin::Pin,
    ptr::{self, NonNull},
    task::Poll,
};

/// Borrowed resources for one application admission turn.
pub struct Turn<'meta, 'work, 'd, O, M, P> {
    pub owner: O,
    pub work: Work<'work, 'd>,
    pub wake: Target<'d>,
    pub mode: &'meta mut M,
    pub report: &'meta mut P,
}

/// # Safety
/// Only the held Body selected by the original committed stream may resume.
pub unsafe trait BodyResume<'d, ID: Identity + 'd>: Sized {
    /// # Safety
    /// The original Streaming output owns this task's held Body permission.
    unsafe fn resume<'slot>(
        entry: schedule::raw::Record<
            'slot,
            'd,
            Self,
            server::Target<'d, ID>,
            schedule::raw::Attached<'slot, 'd, server::Target<'d, ID>>,
        >,
    );
}
type Connection<'d, F, E = event::Retirement> = machine::Connection<
    'd,
    crate::ServerRole,
    F,
    Shared<resident::State<'d>>,
    rules::RejectPush,
    E,
>;

type RequestHead<Q> = <<Q as route::Schema>::Head as request::Projection<Q>>::Data<storage::Bytes>;
type ParsedHead<Q> =
    request::raw::Parsed<request::Head<storage::Bytes, <Q as route::Schema>::Frame>, Q>;
type Product<'d, Tag, Q, Phase> = incoming::raw::Buffered<
    Tag,
    <Q as route::Own<'d, Infallible, Infallible>>::Fields,
    flow::raw::Receiver<
        'd,
        <Q as route::Own<'d, Infallible, Infallible>>::Codec,
        Infallible,
        Infallible,
        Phase,
    >,
    Id<'d>,
>;

impl<I, const N: usize> Requests<I, N> {
    pub(in crate::server) fn flow_wakes<'d, F: rules::Policy, E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, F, E>,
    ) {
        while let Some(wake) = native.poll_wake() {
            self.requests.wake(wake);
        }
    }
}

impl<I> Requests<I, 9> {
    pub fn ingress<'d, ID, R, M, P>(
        &mut self,
        native: &mut Connection<'d, R::Plan>,
        mut core: Pin<&mut R>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        limits: &server::Config,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> Result<Progress, crate::conn::Error>
    where
        ID: Identity + 'd,
        I: Incoming<'d>,
        R: Worker<'d, ID, Incoming = I>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        use sark_core::manifold::{
            server::{Connection as _, Event, drain},
            stream::Message as _,
        };

        let mut events = drain::Events::new(turn.work);
        while let Some(mut ready) = native.ready() {
            if let Some((key, data, boundary)) = ready.data_stream() {
                let flow = unsafe {
                    self.data_ready(
                        ready,
                        key,
                        data,
                        boundary,
                        &mut events,
                        core.as_mut(),
                        registry,
                        index,
                        limits,
                        turn,
                    )
                };
                if flow.is_break() {
                    break;
                }
                continue;
            }
            if events.permit().is_none() {
                break;
            }
            if M::ENABLED
                && let Some(cause) = ready.rejection()
            {
                turn.mode.diagnostic(cause);
            }
            let owner = turn.owner;
            match drain::Ready::take(ready) {
                Event::Head { message, head } => {
                    let key = message.key();
                    turn.mode
                        .observe(life::Event::ExchangeOpened(exchange::Id::new(owner, key)));
                    if let ControlFlow::Break(code) = core.as_mut().begin(
                        head,
                        self,
                        native,
                        key,
                        message.boundary(),
                        registry,
                        index,
                        limits,
                        turn,
                    )? {
                        self.rejected(
                            native,
                            core.as_mut(),
                            registry,
                            index,
                            owner,
                            key,
                            code,
                            turn.mode,
                        );
                    }
                }
                Event::Trailers { message, head } => {
                    self.trailers(
                        native,
                        message.key(),
                        message.boundary(),
                        core.as_mut(),
                        registry,
                        index,
                        limits,
                        turn,
                    );
                    drop(head);
                }
                Event::Reset {
                    stream,
                    reason,
                    retired,
                } => {
                    self.peer_reset(
                        native,
                        stream,
                        numbers::ErrorCode::from_reason(reason),
                        retired,
                        core.as_mut(),
                        registry,
                        index,
                        owner,
                        turn.mode,
                    );
                }
                Event::Retired(write) => {
                    write.release(turn.mode, owner, cause::Staging::PeerRetired)
                }
                Event::Established => turn.mode.observe(life::Event::SessionEstablished(owner)),
                Event::Control => {}
                Event::Data { .. } => unreachable!("data"),
            }
        }
        Ok(events.finish())
    }

    /// # Safety
    /// The key, pointer and boundary came from this unchanged ready loan.
    pub unsafe fn data_ready<'d, ID, R, F, M, P>(
        &mut self,
        ready: ready::raw::Incoming<
            '_,
            'd,
            crate::ServerRole,
            F,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            event::Retirement,
        >,
        key: stream::Key,
        data: NonNull<event::raw::DataPayload<'d>>,
        boundary: Boundary,
        events: &mut Events<'_, 'd>,
        core: Pin<&mut R>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        limits: &server::Config,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> ControlFlow<()>
    where
        ID: Identity + 'd,
        I: Incoming<'d>,
        R: Worker<'d, ID, Incoming = I>,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        let row = self.requests.entry(key).map(Occupied::into_inner);
        if row
            .as_ref()
            .is_some_and(|row| row.lane() == Some(Index::<9>::at::<7>()))
            || events.permit().is_none()
        {
            return ControlFlow::Break(());
        }
        let data = unsafe { data.as_ptr().read() };
        let native = unsafe { ready.finish_data(key, boundary) };
        if let Some(row) = row {
            let control = Self::receive::<_, _, _, _, _, 1, true>(
                row,
                &mut self.body_credit,
                native,
                [data],
                boundary,
                core,
                registry,
                index,
                limits,
                turn,
            );
            self.requests.account(control);
        } else {
            data.discard();
        }
        ControlFlow::Continue(())
    }

    pub fn trailers<'d, ID, R, F, M, P>(
        &mut self,
        native: &mut Connection<'d, F>,
        key: stream::Key,
        boundary: Boundary,
        core: Pin<&mut R>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        limits: &server::Config,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) where
        ID: Identity + 'd,
        I: Incoming<'d>,
        R: Worker<'d, ID, Incoming = I>,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        if matches!(boundary, Boundary::End)
            && let Some(row) = self.requests.entry(key)
        {
            turn.mode
                .observe(life::Event::InputFinished(exchange::Id::new(
                    turn.owner, key,
                )));
            let control = Self::receive::<_, _, _, _, _, 0, true>(
                row.into_inner(),
                &mut self.body_credit,
                native,
                [],
                Boundary::End,
                core,
                registry,
                index,
                limits,
                turn,
            );
            self.requests.account(control);
        }
    }

    pub fn peer_reset<'d, ID, R, F, M>(
        &mut self,
        native: &mut Connection<'d, F>,
        key: stream::Key,
        code: numbers::ErrorCode,
        retired: Option<event::Retirement>,
        mut core: Pin<&mut R>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
    ) where
        ID: Identity + 'd,
        I: Incoming<'d>,
        R: Worker<'d, ID, Incoming = I>,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        if let Some(observer) = mode.observer() {
            observer.cancel(key);
        }
        if let Some(write) = retired {
            write.release(mode, owner, cause::Staging::PeerRetired);
        }
        let call = exchange::Id::new(owner, key);
        let mut active = false;
        if let Some(row) = self.requests.entry(key) {
            unsafe {
                response::raw::entry::<_, _, _, _, 9, false, false>(
                    row.into_inner(),
                    &mut self.body_credit,
                    native,
                    owner,
                    key,
                    mode,
                    code,
                );
            }
            active = true;
        }
        if let Some(task) = R::take_task(registry, index, key) {
            core.as_mut().cancel(task, call, mode);
            active = true;
        }
        if active {
            call.retire(mode, life::Outcome::Cancelled);
        }
    }

    pub fn rejected<'d, ID, R, F, M>(
        &mut self,
        native: &mut Connection<'d, F>,
        mut core: Pin<&mut R>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        owner: conn::Id<'d, ID>,
        key: stream::Key,
        code: numbers::ErrorCode,
        mode: &mut M,
    ) where
        ID: Identity + 'd,
        I: Incoming<'d>,
        R: Worker<'d, ID, Incoming = I>,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key>,
    {
        retire(
            &mut self.requests,
            &mut self.body_credit,
            native,
            owner,
            key,
            mode,
            code,
        );
        let call = exchange::Id::new(owner, key);
        if let Some(task) = R::take_task(registry, index, key) {
            core.as_mut().cancel(task, call, mode);
        }
        call.retire(mode, life::Outcome::Rejected);
    }
}

pub enum Outcome {
    Idle,
    Ingress,
}

pub trait Schedule<'d, ID: Identity + 'd, R: Worker<'d, ID>>: Copy + Default {
    const GUARDED: bool;
    const SLOTS: usize;

    fn take(&mut self) -> works::Guarded;
    fn egress(&mut self);

    fn can_admit<F: rules::Policy>(
        book: &Requests<R::Incoming, 9>,
        native: &mut Connection<'d, F>,
        maximum: usize,
    ) -> bool {
        !book.requests.is_vacant(Index::<9>::at::<8>())
            && native.queued() < maximum
            && native.streams().headers().is_ready()
    }

    fn batch<F, M, P, const MIXED: bool>(
        book: &mut Requests<R::Incoming, 9>,
        mut core: Pin<&mut R>,
        native: &mut Connection<'d, F>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        limits: &server::Config,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        driver: &mut Local<'d>,
    ) -> Progress
    where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        let (progress, emitted) = core
            .as_mut()
            .drive_tasks(turn, native, book, registry, index, limits, driver);
        if emitted {
            if !MIXED {
                book.flow_wakes(native);
            }
            book.pump::<_, _, _, _, _, true, true>(native, core, registry, index, limits, turn);
        }
        progress
    }

    fn is_ready<F: rules::Policy>(
        book: &Requests<R::Incoming, 9>,
        native: &mut Connection<'d, F>,
        limit: usize,
    ) -> bool {
        (Self::GUARDED && Self::can_admit(book, native, limit))
            || !book.requests.is_vacant(Index::<9>::at::<7>())
            || native.has_event()
            || book.requests.has_runnable()
    }

    fn admit<F, M, P, const MIXED: bool>(
        &mut self,
        mut core: Pin<&mut R>,
        book: &mut Requests<R::Incoming, 9>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        native: &mut Connection<'d, F>,
        limits: &server::Config,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        driver: &mut Local<'d>,
        runnable: bool,
        progress: &mut Progress,
    ) -> Outcome
    where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        use works::Guarded;

        if !MIXED {
            book.flow_wakes(native);
        }
        let scope = owner::Scope::Exact(owner::Owner::from(turn.owner));
        let build = !book.requests.is_vacant(Index::<9>::at::<7>());
        let task = core.as_ref().has_work(scope);
        let input = runnable || native.has_event() || native.is_blocked();
        let mut scan = *self;
        for _ in 0..Self::SLOTS {
            let plane = scan.take();
            let ready = match plane {
                Guarded::Admission => Self::can_admit(book, native, limits.max_outbound_bytes),
                Guarded::Build => build,
                Guarded::Task => task,
                Guarded::Ingress => input,
                Guarded::Egress => book.requests.has_runnable(),
            };
            if !ready {
                continue;
            }
            let budget = if matches!(plane, Guarded::Build) {
                turn.work.permit().is_some()
            } else {
                turn.work.remaining() != 0
            };
            if !budget {
                progress.exhaust();
                turn.wake.wake();
                return Outcome::Idle;
            }
            let rearm = match plane {
                Guarded::Admission => {
                    book.lane::<_, _, _, _, _, 8, true>(
                        native,
                        core.as_mut(),
                        registry,
                        index,
                        limits,
                        turn,
                    );
                    progress.record();
                    true
                }
                Guarded::Build => {
                    book.lane::<_, _, _, _, _, 7, true>(
                        native,
                        core.as_mut(),
                        registry,
                        index,
                        limits,
                        turn,
                    );
                    progress.record();
                    true
                }
                Guarded::Task => {
                    let ran = Self::batch::<_, _, _, MIXED>(
                        book,
                        core.as_mut(),
                        native,
                        registry,
                        index,
                        limits,
                        turn,
                        driver,
                    );
                    if ran.is_exhausted() || native.is_blocked() {
                        turn.wake.wake();
                    }
                    progress.merge(ran);
                    true
                }
                Guarded::Ingress => {
                    *self = scan;
                    return Outcome::Ingress;
                }
                Guarded::Egress => {
                    if !MIXED {
                        book.flow_wakes(native);
                    }
                    let report = if build
                        || task
                        || input
                        || (Self::GUARDED
                            && Self::can_admit(book, native, limits.max_outbound_bytes))
                    {
                        book.pump::<_, _, _, _, _, true, true>(
                            native,
                            core.as_mut(),
                            registry,
                            index,
                            limits,
                            turn,
                        )
                    } else {
                        book.pump::<_, _, _, _, _, false, true>(
                            native,
                            core.as_mut(),
                            registry,
                            index,
                            limits,
                            turn,
                        )
                    };
                    if report.turns == 0 {
                        continue;
                    }
                    progress.record();
                    task || report.completed != 0
                }
            };
            *self = scan;
            if rearm {
                core.as_mut().wake(scope);
            }
            return Outcome::Idle;
        }
        Outcome::Idle
    }

    fn after<F, M, P, const MIXED: bool, const RETRY: bool>(
        &mut self,
        mut core: Pin<&mut R>,
        book: &mut Requests<R::Incoming, 9>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        native: &mut Connection<'d, F>,
        limits: &server::Config,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        driver: &mut Local<'d>,
        progress: &mut Progress,
    ) where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        if !MIXED {
            book.flow_wakes(native);
        }
        if book
            .pump::<_, _, _, _, _, true, true>(native, core.as_mut(), registry, index, limits, turn)
            .turns
            != 0
        {
            progress.record();
        }
        if native.is_blocked() && book.requests.has_runnable() {
            if !MIXED {
                book.flow_wakes(native);
            }
            if book
                .pump::<_, _, _, _, _, false, true>(
                    native,
                    core.as_mut(),
                    registry,
                    index,
                    limits,
                    turn,
                )
                .turns
                != 0
            {
                progress.record();
            }
        }
        if RETRY && !progress.has_drained() && !progress.is_exhausted() {
            progress.merge(Self::batch::<_, _, _, MIXED>(
                book,
                core.as_mut(),
                native,
                registry,
                index,
                limits,
                turn,
                driver,
            ));
        }
        self.egress();
        core.wake(owner::Scope::Exact(owner::Owner::from(turn.owner)));
    }
}

impl<'d, ID: Identity + 'd, R: Worker<'d, ID>> Schedule<'d, ID, R> for works::PlainGraph {
    const GUARDED: bool = false;
    const SLOTS: usize = works::PlainGraph::SLOTS;

    fn take(&mut self) -> works::Guarded {
        match works::PlainGraph::take(self) {
            works::Plain::Build => works::Guarded::Build,
            works::Plain::Task => works::Guarded::Task,
            works::Plain::Ingress => works::Guarded::Ingress,
            works::Plain::Egress => works::Guarded::Egress,
        }
    }

    fn egress(&mut self) {
        self.account(works::Plain::Egress);
    }
}

impl<'d, ID: Identity + 'd, R: Worker<'d, ID>> Schedule<'d, ID, R> for works::GuardedGraph {
    const GUARDED: bool = true;
    const SLOTS: usize = works::GuardedGraph::SLOTS;

    fn take(&mut self) -> works::Guarded {
        works::GuardedGraph::take(self)
    }

    fn egress(&mut self) {
        self.account(works::Guarded::Egress);
    }
}

pub trait Worker<'d, ID: Identity + 'd>:
    RowSelect<'d, ID, 9, Evidence = event::Retirement> + Sized
{
    type Plan: rules::Policy;
    type Egress: bound::Bound + 'd;
    type OwnerCause: Debug;
    type RetireCause: Debug;
    type Task;
    type Work: Schedule<'d, ID, Self>;

    fn index(cap: capacity::Count) -> Result<Self::Index, alloc::Error>;

    fn registry(cap: NonZero<u32>) -> Self::Registry;

    fn task_count(index: &Self::Index) -> usize;

    fn take_task<'a>(
        registry: &'a mut Self::Registry,
        index: &mut Self::Index,
        key: stream::Key,
    ) -> Option<Removed<'a, Self::Task>>;

    fn close_tasks<M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self: Pin<&mut Self>,
        registry: &mut Self::Registry,
        index: &mut Self::Index,
        requests: &mut Requests<Self::Incoming, 9>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
    );

    fn register(
        self: Pin<&Self>,
        owner: owner::Owner<server::Target<'d, ID>>,
    ) -> Result<(), Self::OwnerCause>;

    fn try_retire(
        self: Pin<&Self>,
        owner: owner::Owner<server::Target<'d, ID>>,
    ) -> Result<(), Self::RetireCause>;

    fn has_work(self: Pin<&Self>, scope: owner::Scope<server::Target<'d, ID>>) -> bool;

    fn wake(self: Pin<&mut Self>, scope: owner::Scope<server::Target<'d, ID>>) -> queue::Wake;

    fn cancel<M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self: Pin<&mut Self>,
        task: Removed<'_, Self::Task>,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    );

    fn released<F, M>(
        mut self: Pin<&mut Self>,
        conn: &mut Connection<'d, F>,
        tasks: &mut Self::Registry,
        index: &mut Self::Index,
        owner: conn::Id<'d, ID>,
        key: stream::Key,
        code: numbers::ErrorCode,
        mode: &mut M,
    ) where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        response::raw::retire::<_, _, _, _, true, false>(conn, owner, key, mode, code);
        let call = exchange::Id::new(owner, key);
        if let Some(task) = Self::take_task(tasks, index, key) {
            Self::cancel(self.as_mut(), task, call, mode);
        }
        call.retire(mode, life::Outcome::Rejected);
    }

    fn drive_tasks<'work, M, P, F>(
        self: Pin<&mut Self>,
        turn: &mut Turn<'_, 'work, 'd, conn::Id<'d, ID>, M, P>,
        carrier: &mut Connection<'d, F>,
        requests: &mut Requests<Self::Incoming, 9>,
        table: &mut Self::Registry,
        index: &mut Self::Index,
        limits: &server::Config,
        driver: &mut Local<'d>,
    ) -> (Progress, bool)
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy;

    fn begin<M, P>(
        self: Pin<&mut Self>,
        head: state::RetainedHead<
            <Self::Plan as section::Policy>::Block,
            state::Selected<Self::Plan>,
        >,
        requests: &mut Requests<Self::Incoming, 9>,
        carrier: &mut Connection<'d, Self::Plan>,
        key: stream::Key,
        boundary: Boundary,
        tasks: &mut Self::Registry,
        index: &mut Self::Index,
        limits: &server::Config,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>;

    fn begin_prefix<M, P, const PREFIX: usize>(
        self: Pin<&mut Self>,
        head: state::RetainedHead<
            <rules::RetainRaw<PREFIX> as section::Policy>::Block,
            state::Selected<rules::RetainRaw<PREFIX>>,
        >,
        requests: &mut Requests<Self::Incoming, 9>,
        carrier: &mut Connection<'d, rules::RetainRaw<PREFIX>>,
        key: stream::Key,
        boundary: Boundary,
        tasks: &mut Self::Registry,
        index: &mut Self::Index,
        limits: &server::Config,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>;
}

/// # Safety
/// Each operation consumes only its original selected row and matching credit loan.
pub unsafe trait RowSelect<'d, ID: Identity + 'd, const N: usize, const TASK: bool = true>:
    Sized
{
    type Incoming: Incoming<'d>;
    type Evidence: event::Evidence;
    type Registry;
    type Index;

    fn data<O: credit::Origin, F, M, P, const DATA: usize>(
        self: Pin<&mut Self>,
        input: credit::raw::Loan<slot::Occupied<'_, Entry<'_, stream::Key, Self::Incoming, N>>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, Self::Evidence>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        tasks: &mut Self::Registry,
        index: &mut Self::Index,
        limits: &server::Config,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Diagnostics<conn::Id<'d, ID>, M, Self::Evidence, TASK>;

    unsafe fn select<O: credit::Origin, F, M, P, const LANE: usize>(
        self: Pin<&mut Self>,
        input: credit::raw::Loan<slot::Occupied<'_, Entry<'_, stream::Key, Self::Incoming, N>>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, Self::Evidence>,
        tasks: &mut Self::Registry,
        index: &mut Self::Index,
        limits: &server::Config,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Diagnostics<conn::Id<'d, ID>, M, Self::Evidence, TASK>;
}

pub unsafe trait Queued<'d, ID: Identity + 'd, R: Worker<'d, ID>>:
    task::Storage<'d> + BodyResume<'d, ID>
{
    fn poll<'plane, 'call, 'turn, M, P, F>(
        selected: Lease<
            schedule::raw::Record<
                'plane,
                'd,
                Self,
                server::Target<'d, ID>,
                owned::Dequeued<'plane, 'd, server::Target<'d, ID>>,
            >,
            lease::Open,
        >,
        cx: Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        quotas: &mut Self::Quotas,
        requests: &mut Runtime<stream::Key, R::Incoming, crate::conn::DataBlock, 9>,
        account: &mut credit::raw::Account,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, R::Task>,
        limits: &server::Config,
        carrier: &mut Connection<'d, F>,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        sent: &mut bool,
    ) -> (Flow, ControlTurn<crate::conn::DataBlock>)
    where
        'd: 'call,
        'turn: 'call,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy;

    /// # Safety
    /// Entry and row name the same published Head. The exclusive native
    /// connection retains its idle-header admission through consumption.
    unsafe fn consume_head<'slot, 'reg, 'row, M, P, F>(
        entry: schedule::raw::Record<
            'slot,
            'd,
            Self,
            server::Target<'d, ID>,
            schedule::raw::Attached<'slot, 'd, server::Target<'d, ID>>,
        >,
        binding: registry::Entry<'reg, R::Task>,
        row: entry::raw::Slot<'row, stream::Key, R::Incoming, 9, true>,
        quotas: &mut Self::Quotas,
        carrier: &mut Connection<'d, F>,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        'd: 'row,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy;
}

pub struct Requests<I, const N: usize> {
    pub(in crate::server) requests: Runtime<stream::Key, I, crate::conn::DataBlock, N>,
    pub(in crate::server) body_credit: credit::raw::Account,
}

impl<I, const N: usize> Requests<I, N> {
    pub fn try_new(capacity: capacity::Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            requests: Runtime::try_bounded(capacity, capacity)?,
            body_credit: credit::raw::Account::new(),
        })
    }

    pub fn parts(
        &self,
    ) -> (
        &Runtime<stream::Key, I, crate::conn::DataBlock, N>,
        &credit::raw::Account,
    ) {
        (&self.requests, &self.body_credit)
    }

    /// # Safety
    /// Keep the original row store and credit authority paired.
    pub unsafe fn parts_mut(
        &mut self,
    ) -> (
        &mut Runtime<stream::Key, I, crate::conn::DataBlock, N>,
        &mut credit::raw::Account,
    ) {
        (&mut self.requests, &mut self.body_credit)
    }

    pub(in crate::server) fn receive<
        'd,
        ID: Identity + 'd,
        F,
        M,
        P,
        R,
        const DATA: usize,
        const TASK: bool,
    >(
        selected: Entry<'_, stream::Key, I, N>,
        account: &mut credit::raw::Account,
        conn: &mut Connection<'d, F, R::Evidence>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        mut router: Pin<&mut R>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        limits: &server::Config,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        I: Incoming<'d>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Diagnostics<conn::Id<'d, ID>, M, R::Evidence, TASK>,
        R: RowSelect<'d, ID, N, TASK, Incoming = I>,
    {
        account.scope(|mut ledger| {
            let mut selected = mem::ManuallyDrop::new(selected);
            let input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let mut protocol = unsafe { ledger.bind_mut(&mut *conn) };
            R::data(
                router.as_mut(),
                input,
                &mut ledger,
                unsafe { protocol.as_mut_ptr().as_mut() },
                data,
                boundary,
                registry,
                index,
                limits,
                turn,
            )
        })
    }

    pub(in crate::server) fn pump<
        'd,
        ID: Identity + 'd,
        F,
        M,
        P,
        R,
        const ROUND: bool,
        const TASK: bool,
    >(
        &mut self,
        conn: &mut Connection<'d, F, R::Evidence>,
        mut router: Pin<&mut R>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        limits: &server::Config,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> Report
    where
        F: rules::Policy,
        I: Incoming<'d>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Diagnostics<conn::Id<'d, ID>, M, R::Evidence, TASK>,
        R: RowSelect<'d, ID, N, TASK, Incoming = I>,
    {
        let mut round = self.requests.round::<ROUND>();
        while let Some((entry, advance)) = round.next() {
            if conn.queued() >= limits.max_outbound_bytes {
                break;
            }
            let Some(_permit) = turn.work.permit() else {
                break;
            };
            let turn = self.body_credit.scope(|mut ledger| {
                let mut entry = mem::ManuallyDrop::new(entry);
                let input = unsafe { ledger.bind_mut(&mut *entry).into_slot() };
                let mut protocol = unsafe { ledger.bind_mut(&mut *conn) };
                unsafe {
                    R::select::<_, _, _, _, 0>(
                        router.as_mut(),
                        input,
                        &mut ledger,
                        protocol.as_mut_ptr().as_mut(),
                        registry,
                        index,
                        limits,
                        turn,
                    )
                }
            });
            advance.account(turn);
        }
        round.finish().1
    }

    pub(in crate::server::task) fn lane<
        'd,
        ID: Identity + 'd,
        F,
        M,
        P,
        R,
        const LANE: usize,
        const TASK: bool,
    >(
        &mut self,
        conn: &mut Connection<'d, F, R::Evidence>,
        mut router: Pin<&mut R>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        limits: &server::Config,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) where
        F: rules::Policy,
        I: Incoming<'d>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Diagnostics<conn::Id<'d, ID>, M, R::Evidence, TASK>,
        R: RowSelect<'d, ID, N, TASK, Incoming = I>,
    {
        let Some(selected) = self.requests.front(Index::<N>::at::<LANE>()) else {
            return;
        };
        let turn = self.body_credit.scope(|mut ledger| {
            let mut selected = mem::ManuallyDrop::new(selected);
            let input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let mut protocol = unsafe { ledger.bind_mut(&mut *conn) };
            unsafe {
                R::select::<_, _, _, _, LANE>(
                    router.as_mut(),
                    input,
                    &mut ledger,
                    protocol.as_mut_ptr().as_mut(),
                    registry,
                    index,
                    limits,
                    turn,
                )
            }
        });
        self.requests.account(turn);
    }

    pub fn close<'d, ID: Identity + 'd, F, M>(
        &mut self,
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
    ) where
        I: Incoming<'d>,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key>,
    {
        use sark_core::manifold::server::{Connection as _, Event, drain};
        while let Some(ready) = carrier.ready() {
            if let Some(cause) = ready.rejection() {
                M::diagnostic(mode, cause);
            }
            let write = match drain::Ready::take(ready) {
                Event::Retired(write) => Some(write),
                Event::Reset { retired: write, .. } => write,
                _ => None,
            };
            if let Some(write) = write {
                write.release(mode, owner, cause::Staging::PeerRetired);
            }
        }
        if !self.requests.is_empty() {
            for at in 0..self.requests.capacity() {
                let Some(entry) = self.requests.entry_at_mut(at) else {
                    continue;
                };
                let key = entry.key();
                unsafe {
                    response::raw::entry::<_, _, _, _, N, false, true>(
                        entry.into_inner(),
                        &mut self.body_credit,
                        carrier,
                        owner,
                        key,
                        mode,
                        numbers::ErrorCode::NoError,
                    );
                }
                exchange::Id::new(owner, key).retire(mode, life::Outcome::Cancelled);
            }
        }
        carrier.transfer().discard(owner, mode);
    }
}

impl<I> Requests<I, 9> {
    pub fn retired<'d, ID: Identity + 'd, R, F, M>(
        &self,
        index: &R::Index,
        carrier: &Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
    ) where
        I: Incoming<'d>,
        R: Worker<'d, ID, Incoming = I>,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key>,
    {
        let Some(observer) = mode.observer() else {
            return;
        };
        let count = R::task_count(index);
        let held = self.body_credit.retained();
        let empty = self.requests.is_empty();
        let req_ok = empty && count == 0;
        let res_ok = empty && carrier.queued() == 0;
        life::Observer::audit(
            observer,
            owner,
            audit::Snapshot::default()
                .request(
                    self.requests.len(),
                    held.bytes(),
                    held.chunks().into_raw() as usize,
                    usize::from(!self.requests.is_vacant(Index::<9>::at::<7>())),
                )
                .owner_bytes(usize::from(!req_ok))
                .owners(usize::from(!req_ok))
                .task(count, count, 0)
                .streams(0, 0, usize::from(count != 0))
                .wire_bytes(0)
                .stage_bytes(usize::from(!res_ok)),
        );
        life::Observer::observe(observer, life::Event::SessionClosed(owner));
    }

    pub fn reject_head<'d, ID, R, Tag: Copy, F, M>(
        &mut self,
        router: Pin<&mut R>,
        conn: &mut Connection<'d, F, event::Retirement>,
        tasks: &mut R::Registry,
        index: &mut R::Index,
        owner: conn::Id<'d, ID>,
        key: stream::Key,
        boundary: Boundary,
        code: Code,
        tag: Tag,
        limits: &server::Config,
        mode: &mut M,
    ) where
        ID: Identity + 'd,
        I: Incoming<'d>,
        R: Worker<'d, ID, Incoming = I>,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(exchange::Id::new(owner, key)));
        }
        if let Err(code) = unsafe {
            response::raw::Status::<Tag>::queue::<_, conn::Id<'d, ID>, _, _, _, 9, true>(
                &mut self.requests,
                conn,
                key,
                limits.max_outbound_bytes,
                code,
                tag,
                mode,
            )
        } {
            self.rejected(conn, router, tasks, index, owner, key, code, mode);
        }
    }

    pub fn expire<'d, ID: Identity + 'd, R, M, D, F>(
        &mut self,
        router: Pin<&mut R>,
        tasks: &mut R::Registry,
        conn: conn::Id<'d, ID>,
        index: &mut R::Index,
        carrier: &mut machine::Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
        mode: &mut Projection<'_, 'd, M, D>,
    ) -> Deadline
    where
        ID: Identity + 'd,
        I: Incoming<'d>,
        R: Worker<'d, ID, Incoming = I>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key>,
        D: timers::Policy<'d>,
        F: rules::Policy,
    {
        use crate::server::task::timers::Due;
        use sark_core::{deadline, life::Mode as _};
        let due = match mode.poll_due() {
            deadline::Poll::Idle => return Deadline::Ready,
            deadline::Poll::Renewed => return Deadline::Wake,
            deadline::Poll::Expired(due) => due,
        };
        match due {
            Due::Exchange { key, phase } => {
                let xchg = identify(conn, key);
                let mut expiry = None;
                if let Some(task) = R::take_task(tasks, index, key) {
                    expiry = Some(xchg.begin_expiry(mode, phase));
                    R::cancel(router, task, xchg, mode);
                }
                match self.requests.entry(key) {
                    Some(entry) => {
                        if expiry.is_none() {
                            expiry = Some(xchg.begin_expiry(mode, phase));
                        }
                        unsafe {
                            response::raw::entry::<_, _, _, _, 9, true, false>(
                                entry.into_inner(),
                                &mut self.body_credit,
                                carrier,
                                conn,
                                key,
                                mode,
                                numbers::ErrorCode::Cancel,
                            );
                        }
                    }
                    None => {
                        let done = if expiry.is_some() {
                            carrier.streams().retire(key, numbers::ErrorCode::Cancel)
                        } else {
                            if let Some(observer) = mode.observer() {
                                Transitions::cancel(observer, key);
                            }
                            carrier
                                .streams()
                                .cancel_input(key, numbers::ErrorCode::Cancel)
                        };
                        if let Some(write) = done {
                            write.release(mode, conn, cause::Staging::Reset);
                        }
                    }
                }
                if let Some(expiry) = expiry {
                    expiry.finish(mode);
                }
                Deadline::Expired
            }
            Due::Critical => Deadline::Critical,
        }
    }
}

pub struct Streams<'slot, 'brand, 'd, F, ID: Identity + 'd, Case, const N: usize> {
    pub scope: Scope<'brand, Pin<&'slot mut schedule::Pool<'d, F, ID, server::Target<'d, ID>>>>,
    pub table: &'slot mut registry::Table,
    pub index:
        &'slot mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
    pub quota: [&'slot mut u32; N],
    pub connection: conn::Id<'d, ID>,
    pub key: stream::Key,
    pub parent: wake::RootWaker<'d>,
    pub tag: Case,
}

impl<'slot, 'brand, 'd, F, ID, Case, S, const N: usize> StreamSlot<S>
    for Streams<'slot, 'brand, 'd, F, ID, Case, N>
where
    ID: Identity + 'd,
    Case: schedule::raw::Variant<F, Value = Body<Case, S>>,
{
    type Owner = Result<
        Option<(
            schedule::raw::Record<
                'slot,
                'd,
                F,
                server::Target<'d, ID>,
                schedule::raw::Attached<'slot, 'd, server::Target<'d, ID>>,
                Case,
            >,
            registry::Entry<'slot, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
            [&'slot mut u32; N],
        )>,
        numbers::ErrorCode,
    >;

    fn insert(self, source: Option<S>) -> Self::Owner {
        const {
            assert!(N <= 1);
        }
        let Some(source) = source else {
            return Ok(None);
        };
        let binding = match self.table.vacant(self.index, self.key) {
            Ok(binding) => binding,
            Err(error) => {
                drop(source);
                return Err(error.code());
            }
        };
        let mut quota = self.quota;
        if quota.first().is_some_and(|left| **left == 0) {
            drop(source);
            drop(binding);
            return Err(numbers::ErrorCode::RefusedStream);
        }
        let admitted = match self
            .scope
            .into_admit(owner::Owner::from(self.connection), self.parent)
        {
            Ok(admitted) => admitted,
            Err(error) => {
                drop(source);
                drop(binding);
                return Err(ErrorCode::from(task::Error::Admission(error).rejection()));
            }
        };
        let target = binding.target();
        let (id, state) = admitted.install::<Case>(
            Body {
                tag: self.tag,
                held: true,
                stream: source,
            },
            target,
        );
        for left in &mut quota {
            **left -= 1;
        }
        let binding = binding.insert(id);
        let state = state.idle();
        Ok(Some((state, binding, quota)))
    }
}
/// # Safety
/// The native Head and Body layouts match this original row's selected variants.
pub unsafe trait Incoming<'d>: Sized {
    type HeadTag: Copy;
    type BodyTag: Copy;
    type BodyState;
    fn state(value: &Self::BodyState) -> State;
    const HEAD: Self::HeadTag;
    const BODY: Self::BodyTag;

    fn reset<C: Copy, F, E, O, M, const LOCAL: bool, const CLOSED: bool>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, E>,
        owner: C,
        key: stream::Key,
        mode: &mut M,
        code: numbers::ErrorCode,
    ) -> Result<(), payload::Error>
    where
        F: rules::Policy,
        E: event::Evidence,
        O: credit::Origin,
        M: life::Mode<C, stream::Key>;

    unsafe fn receive<
        F,
        E,
        O,
        Owner: Copy,
        M,
        C,
        H,
        Tag: Copy,
        Prefix,
        const N: usize,
        const TASK: bool,
        const DATA: usize,
        const READY: usize,
    >(
        carrier: &mut Connection<'d, F, E>,
        owner: Owner,
        limits: &server::Config,
        mut selected: credit::raw::Loan<
            slot::Occupied<'_, entry::raw::Slot<'_, stream::Key, Self, N, true>>,
            O,
        >,
        done_tag: Tag,
        ready: [Tag; READY],
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mode: &mut M,
    ) where
        F: rules::Policy,
        E: event::Evidence,
        O: credit::Origin,
        C: flow::raw::Buffer<'d>,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    {
        const {
            assert!(DATA <= 1 && READY <= 1);
            assert!(
                READY == 0
                    || offset_of!(incoming::raw::Buffered<Tag,H,flow::raw::Receiver<'d,C,Infallible,Infallible,admit::Buffered>,Prefix>,body)
                        == offset_of!(incoming::raw::Buffered<Tag,H,flow::raw::Receiver<'d,C,Infallible,Infallible,admit::Buffered,C::Parts>,Prefix>,body)
            );
        }
        let original = selected.as_mut_ptr();
        let pointer = unsafe { (*original.as_ptr()).as_mut_ptr() };
        let mut root = unsafe { selected.project(pointer.cast::<Self>()) }.into_uninit();
        let metadata = unsafe { original.as_ptr().read() };
        let storage = root.as_mut_ptr();
        let selected = storage.cast::<incoming::raw::Buffered<
            Tag,
            H,
            flow::raw::Receiver<'d, C, Infallible, Infallible>,
            Prefix,
        >>();
        let finished = storage.cast::<incoming::raw::Buffered<
            Tag,
            H,
            flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
            Prefix,
        >>();
        let dest = unsafe { ptr::addr_of_mut!((*finished.as_ptr()).body) };
        let key = metadata.key();
        let call = exchange::Id::new(owner, key);
        let mut receiver = unsafe {
            root.reborrow()
                .project(NonNull::new_unchecked(ptr::addr_of_mut!(
                    (*selected.as_ptr()).body
                )))
                .into_slot()
        };
        if DATA != 0 {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
        }
        let (receiver, code) = 'receive: {
            let mut evidence = mode.body(call);
            for data in data {
                let max = receiver.bound();
                let (source, permit) = data.into_parts();
                let result = unsafe {
                    flow::raw::Receiver::join(
                        &mut receiver.reborrow(),
                        ledger,
                        &mut evidence,
                        source,
                        carrier.ingress_root(),
                        limits.request(max),
                        limits.connection(),
                    )
                };
                match result {
                    Ok(()) => drop(permit),
                    Err(flow::PushError::Body(error)) => {
                        drop(permit);
                        drop(evidence);
                        if TASK {
                            M::diagnostic(mode, &error);
                        }
                        break 'receive (receiver, payload::Error::Body(error).code());
                    }
                    Err(flow::PushError::Codec(rejected)) => {
                        drop(evidence);
                        let code;
                        if TASK {
                            M::diagnostic(mode, rejected.error());
                            code = ErrorCode::from(<C as flow::raw::Buffer<'d>>::reject_join(
                                rejected.error(),
                            ));
                            drop(rejected);
                            drop(permit);
                        } else {
                            let (source, error) = rejected.into_parts();
                            code =
                                ErrorCode::from(<C as flow::raw::Buffer<'d>>::reject_join(&error));
                            drop(source);
                            drop(permit);
                            drop(error);
                        }
                        break 'receive (receiver, code);
                    }
                }
            }
            if DATA != 0 && matches!(boundary, Boundary::More) {
                drop(evidence);
                drop(receiver.into_uninit());
                drop(root);
                drop(unsafe { metadata.assume_init() });
                return;
            }
            drop(receiver.into_uninit());
            let body = match unsafe {
                incoming::raw::Buffered::<
                    Tag,
                    H,
                    flow::raw::Receiver<'d, C, Infallible, Infallible>,
                    Prefix,
                >::buffer(&mut root)
            } {
                Ok(()) => unsafe {
                    root.reborrow()
                        .project(NonNull::new_unchecked(dest))
                        .into_slot()
                },
                Err(error) => {
                    let receiver = unsafe {
                        root.reborrow()
                            .project(NonNull::new_unchecked(ptr::addr_of_mut!(
                                (*selected.as_ptr()).body
                            )))
                            .into_slot()
                    };
                    drop(evidence);
                    if TASK {
                        M::diagnostic(mode, &error);
                    }
                    break 'receive (receiver, payload::Error::Body(error).code());
                }
            };
            if TASK {
                unsafe { ptr::addr_of_mut!((*selected.as_ptr()).tag).write(done_tag) };
            }
            for tag in ready {
                let body = body.admit(ledger, &mut evidence);
                drop(body.into_uninit());
                credit::Mutation::BuildReady.record(&mut evidence);
                drop(evidence);
                drop(root);
                unsafe { ptr::addr_of_mut!((*selected.as_ptr()).tag).write(tag) };
                let mut metadata = unsafe { metadata.assume_init() };
                metadata.move_to_back(if carrier.queued() >= limits.max_outbound_bytes {
                    Index::<N>::at::<4>()
                } else {
                    Index::<N>::at::<0>()
                });
                if let Some(observer) = mode.observer() {
                    Transitions::transition(observer, call.stream(), Transition::ResponseReady);
                }
                return;
            }
            drop(evidence);
            drop(body.into_uninit());
            drop(root);
            if !TASK {
                unsafe { ptr::addr_of_mut!((*selected.as_ptr()).tag).write(done_tag) };
            }
            let mut metadata = unsafe { metadata.assume_init() };
            if !TASK {
                metadata.move_to_back(if carrier.queued() >= limits.max_outbound_bytes {
                    Index::<N>::at::<4>()
                } else {
                    Index::<N>::at::<0>()
                });
            }
            return;
        };
        let vacant = metadata.into_uninit();
        let prefix = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*selected.as_ptr()).prefix)
                    .cast::<mem::MaybeUninit<Prefix>>(),
            )
            .assume_init()
        };
        let head = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*selected.as_ptr()).head).cast::<mem::MaybeUninit<H>>(),
            )
            .assume_init()
        };
        drop(prefix);
        drop(head);
        let release = receiver.release();
        let code = match release.try_abandon(ledger, &mut mode.body(call)) {
            Ok(()) => code,
            Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
        };
        drop(root);
        drop(vacant);
        if TASK {
            reject::<_, _, _, _, true>(carrier, call, code, mode);
        } else {
            carrier.streams().cancel(key, code);
        }
    }

    unsafe fn finished<
        B: body::Release,
        O,
        C: Copy,
        F,
        E,
        M,
        const N: usize,
        const TASK: bool,
        const DATA: usize,
    >(
        mut input: credit::raw::Loan<
            slot::Occupied<'_, entry::raw::Slot<'_, stream::Key, Self, N, true>>,
            O,
        >,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, E>,
        owner: C,
        mode: &mut M,
    ) where
        O: credit::Origin,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
    {
        const {
            assert!(DATA <= 1);
        }
        let key = input.key();
        let call = identify(owner, key);
        if DATA != 0 {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
        }
        for data in data {
            data.discard();
        }
        if DATA == 0 {
            drop(input.into_uninit());
            return;
        }
        let original = input.as_mut_ptr();
        let pointer = unsafe { (*original.as_ptr()).as_mut_ptr() }.cast::<B>();
        let input = unsafe { input.project(pointer) };
        let row = unsafe { original.as_ptr().read() };
        let vacant = row.into_uninit();
        let released = input.release().try_abandon(ledger, &mut mode.body(call));
        drop(vacant);
        let code = match released {
            Ok(()) => numbers::ErrorCode::ProtocolError,
            Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
        };
        if TASK {
            reject::<_, _, _, _, true>(carrier, call, code, mode);
        } else {
            carrier.streams().cancel(key, code);
        }
    }

    fn output<O, C: Copy, M, const N: usize, const DATA: usize, const OBSERVE: bool>(
        input: credit::raw::Loan<slot::Occupied<'_, Entry<'_, stream::Key, Self, N>>, O>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        owner: C,
        mode: &mut M,
    ) where
        O: credit::Origin,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
    {
        const {
            assert!(DATA <= 1);
        }
        if OBSERVE && DATA != 0 {
            let call = identify(owner, input.key());
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
        }
        for data in data {
            data.discard();
        }
        drop(input.into_uninit());
    }

    unsafe fn ready<B, O, F, E, const DATA: usize>(
        mut input: credit::raw::Loan<slot::Occupied<'_, Entry<'_, stream::Key, Self>>, O>,
        data: [event::raw::DataPayload<'d>; DATA],
        carrier: &mut Connection<'d, F, E>,
    ) where
        O: credit::Origin,
        F: rules::Policy,
        E: event::Evidence,
    {
        const {
            assert!(DATA <= 1);
        }
        for data in data {
            data.discard();
        }
        if DATA == 0 {
            drop(input.into_uninit());
            return;
        }
        let key = input.key();
        let original = input.as_mut_ptr();
        let pointer = unsafe { (*original.as_ptr()).as_mut_ptr() }.cast::<B>();
        let input = unsafe { input.project(pointer) };
        let row = unsafe { original.as_ptr().read() };
        let vacant = row.into_uninit();
        drop(input);
        drop(vacant);
        carrier
            .streams()
            .cancel(key, numbers::ErrorCode::ProtocolError);
    }

    /// # Safety
    /// The selected Buffered<Tag,RequestHead<Q>,Body<Parts>,Prefix> has a unit Sync prefix or disjoint uninitialized TASK Head.
    /// The caller retains the original pump output admission and Work permit through this loan.
    unsafe fn respond<
        Tag: Copy,
        Prefix,
        Q,
        C,
        Route,
        S,
        O,
        F,
        E,
        Owner: Copy,
        M,
        P,
        A,
        const N: usize,
        const TASK: bool,
    >(
        input: credit::raw::Loan<slot::Occupied<'_, Entry<'_, stream::Key, Self, N>>, O>,
        carrier: &mut Connection<'d, F, E>,
        owner: Owner,
        app: &S,
        storage: A,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        Q: route::Schema<Body = C>,
        C: flow::raw::Buffer<'d>,
        O: credit::Origin,
        Route: manifold::Route<S, Request = Q>,
        for<'v> Q: route::Project<
                'd,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        for<'v> Route: manifold::Invoke<
                'd,
                S,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Diagnostics<Owner, M, E, TASK>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: Stored<'d, Owner>,
    {
        let mut backing = mem::ManuallyDrop::new(input.into_uninit());
        let mut row = unsafe { backing.as_mut_ptr().as_mut().assume_init_read() };
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let pointer = row.as_mut_ptr().cast::<incoming::raw::Buffered<
            Tag,
            RequestHead<Q>,
            flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered, C::Parts>,
            Prefix,
        >>();
        let body = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*pointer.as_ptr()).body).cast::<mem::MaybeUninit<
                    flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered, C::Parts>,
                >>(),
            )
            .assume_init()
        };
        let head = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*pointer.as_ptr()).head)
                    .cast::<mem::MaybeUninit<RequestHead<Q>>>(),
            )
            .assume_init()
        };
        if TASK {
            unsafe {
                complete_buffered::<Self, Q, C, Route, S, _, F, E, Owner, M, P, A, N, true, TASK>(
                    row, head, body, carrier, owner, app, storage, mode, report,
                )
            }
        } else {
            let head = head.into_inner();
            unsafe {
                complete_buffered::<Self, Q, C, Route, S, _, F, E, Owner, M, P, A, N, true, TASK>(
                    row, head, body, carrier, owner, app, storage, mode, report,
                )
            }
        }
    }

    unsafe fn start<
        'turn,
        Tag: Copy,
        Prefix,
        Q,
        C,
        Route,
        S,
        F,
        E,
        Owner: Copy,
        M,
        P,
        A,
        const N: usize,
        const TASK: bool,
    >(
        requests: &mut Runtime<stream::Key, Self, crate::conn::DataBlock, N>,
        account: &mut credit::raw::Account,
        key: stream::Key,
        head: RequestHead<Q>,
        length: Option<usize>,
        max_body: usize,
        boundary: Boundary,
        [open_tag, ready]: [Tag; 2],
        work: Work<'turn, 'd>,
        limits: &server::Config,
        carrier: &mut Connection<'d, F, E>,
        owner: Owner,
        app: &S,
        storage: A,
        mode: &mut M,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        Q: route::Schema<Body = C>,
        C: flow::raw::Buffer<'d>,
        Route: manifold::Route<S, Request = Q>,
        for<'v> Q: route::Project<
                'd,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        for<'v> Route: manifold::Invoke<
                'd,
                S,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Diagnostics<Owner, M, E, TASK>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: Stored<'d, Owner>,
    {
        let run = if requests.is_empty() {
            work.lease()
        } else {
            None
        };
        account.scope(|mut ledger| {
            let selected = {
                let requests: &mut Records<stream::Key, Self, N> = requests;
                requests.try_vacant(key, ())
            };
            let mut selected = mem::ManuallyDrop::new(selected);
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let call = identify(owner, key);
            let start = match admit::Plan::new(
                <C as flow::raw::Buffer<'d>>::INTAKE.retention(),
                max_body,
                admit::Length::from_option(length),
            )
            .try_start(limits.max_request_body_bytes, boundary)
            {
                Ok(start) => start,
                Err(error) => {
                    if TASK {
                        if matches!(boundary, Boundary::End) {
                            mode.observe(life::Event::InputFinished(call));
                        }
                        drop(head);
                        drop(input);
                    } else {
                        drop(input);
                        drop(head);
                    }
                    return Ok(ControlFlow::Break(payload::Error::Body(error).code()));
                }
            };
            if TASK {
                mode.observe(life::Event::HeadAdmitted(call));
                if matches!(boundary, Boundary::End) {
                    mode.observe(life::Event::InputFinished(call));
                }
            }
            let mut row = match unsafe { input.as_mut_ptr().as_ptr().read() } {
                Ok((row, ())) => row,
                Err(error) => {
                    drop(input.into_uninit());
                    drop(head);
                    return if TASK {
                        Err(Error::Incoming(error))
                    } else {
                        Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                    };
                }
            };
            let pointer = row.as_mut_ptr().cast::<mem::MaybeUninit<Self>>();
            let vacant = unsafe { input.vacate(pointer) };
            let turn = unsafe {
                start_buffered::<Self, Tag, Prefix, Q, C, Route, S, F, E, _, Owner, M, P, A, N, TASK>(
                    row,
                    vacant,
                    head,
                    start,
                    [open_tag, ready],
                    &mut ledger,
                    run,
                    limits,
                    carrier,
                    owner,
                    app,
                    storage,
                    mode,
                    report,
                )
            };
            requests.account(turn);
            Ok(ControlFlow::Continue(()))
        })
    }

    unsafe fn guarded<
        'turn,
        Tag: Copy,
        Prefix,
        Q,
        C,
        Route,
        G,
        S,
        F,
        E,
        Owner: Copy,
        M,
        P,
        A,
        const N: usize,
        const TASK: bool,
    >(
        requests: &mut Runtime<stream::Key, Self, crate::conn::DataBlock, N>,
        account: &mut credit::raw::Account,
        key: stream::Key,
        head: ParsedHead<Q>,
        method: &Method,
        length: Option<usize>,
        max_body: usize,
        boundary: Boundary,
        [open_tag, ready]: [Tag; 2],
        [hold_tag, stop_tag]: [Tag; 2],
        work: Work<'turn, 'd>,
        limits: &server::Config,
        carrier: &mut Connection<'d, F, E>,
        owner: Owner,
        app: &S,
        storage: A,
        mode: &mut M,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        Q: route::Schema<Body = C>,
        C: flow::raw::Buffer<'d>,
        Route: manifold::Route<S, Request = Q>,
        for<'v> Q: route::Project<
                'd,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        for<'v> Route: manifold::Invoke<
                'd,
                S,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Diagnostics<Owner, M, E, TASK>,
        G: guard::Guard<S>,
        Q::Head: request::Read<Q>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: Stored<'d, Owner>,
    {
        let run = if requests.is_empty() {
            work.lease()
        } else {
            None
        };
        account.scope(|mut ledger| {
            let selected = {
                let requests: &mut Records<stream::Key, Self, N> = requests;
                requests.try_vacant(key, ())
            };
            let mut selected = mem::ManuallyDrop::new(selected);
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let call = identify(owner, key);
            let start = match admit::Plan::new(
                <C as flow::raw::Buffer<'d>>::INTAKE.retention(),
                max_body,
                admit::Length::from_option(length),
            )
            .try_start(limits.max_request_body_bytes, boundary)
            {
                Ok(start) => start,
                Err(error) => {
                    if TASK && matches!(boundary, Boundary::End) {
                        mode.observe(life::Event::InputFinished(call));
                    }
                    let code = payload::Error::Body(error).code();
                    if TASK {
                        drop(head);
                        drop(input);
                    } else {
                        drop(input);
                        drop(head);
                    }
                    return Ok(ControlFlow::Break(code));
                }
            };
            if TASK {
                mode.observe(life::Event::HeadAdmitted(call));
            }
            if TASK && matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
            let writable =
                carrier.queued() < limits.max_outbound_bytes && carrier.streams().headers().is_ready();
            let mut row = match unsafe { input.as_mut_ptr().as_ptr().read() } {
                Ok((row, ())) => row,
                Err(error) => {
                    drop(input.into_uninit());
                    if !TASK && writable {
                        drop(error);
                        let mut head = mem::ManuallyDrop::new(head);
                        let pointer = NonNull::from(&mut *head);
                        'checked: {
                            let borrowed = head.owner().borrow();
                            let check = guard::Head::from_parts(
                                method,
                                borrowed.form(),
                                Some(borrowed.path()),
                                borrowed.authority(),
                            );
                            let reply = match G::check::<Infallible>(check, app) {
                                ControlFlow::Continue(()) => break 'checked,
                                ControlFlow::Break(reply) => reply,
                            };
                            return Ok(unsafe {
                                denied_unretained::<_, _, _, _, Owner, M, P, TASK>(
                                    pointer, reply, carrier, key, owner, mode, report,
                                )
                            });
                        }
                        let head = mem::ManuallyDrop::into_inner(head);
                        drop(<Q::Head as request::Read<Q>>::project(head));
                        return Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm));
                    }
                    drop(head);
                    return if writable || !TASK {
                        Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                    } else {
                        Err(Error::Incoming(error))
                    };
                }
            };
            let target = row.as_mut_ptr().cast::<mem::MaybeUninit<Self>>();
            let vacant = unsafe { input.vacate(target) };
            if !writable {
                unsafe {
                    initialize_buffered::<Self, Tag, ParsedHead<Q>, Prefix, C, _, N>(
                        row,
                        vacant,
                        head,
                        start,
                        [hold_tag, stop_tag],
                        if TASK {
                            Index::at::<8>()
                        } else {
                            Index::at::<4>()
                        },
                    )
                };
                return Ok(ControlFlow::Continue(()));
            }
            let (row, vacant, head) = match unsafe {
                initial_guard::<Self, Q, G, S, _, F, E, Owner, M, P, N, TASK>(
                    row,
                    vacant,
                    head,
                    method,
                    app,
                    &mut ledger,
                    carrier,
                    owner,
                    mode,
                    report,
                )
            } {
                Ok(request) => request,
                Err(control) => return Ok(control),
            };
            let turn = unsafe {
                start_buffered::<Self, Tag, Prefix, Q, C, Route, S, F, E, _, Owner, M, P, A, N, TASK>(
                    row,
                    vacant,
                    head,
                    start,
                    [open_tag, ready],
                    &mut ledger,
                    run,
                    limits,
                    carrier,
                    owner,
                    app,
                    storage,
                    mode,
                    report,
                )
            };
            requests.account(turn);
            Ok(ControlFlow::Continue(()))
        })
    }

    unsafe fn guard_open<
        'row,
        'value,
        Q,
        C,
        G,
        S,
        Tag: Copy,
        Prefix,
        O,
        F,
        E,
        Owner: Copy,
        M,
        P,
        const N: usize,
        const TASK: bool,
        const LOCAL: bool,
    >(
        selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, Self, N>>, O>,
        method: &Method,
        next: Tag,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, E>,
        owner: Owner,
        limits: &server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> ControlFlow<numbers::ErrorCode>
    where
        Q: route::Schema<Body = C>,
        Q::Head: request::Read<Q>,
        C: flow::raw::Buffer<'d>,
        G: guard::Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Diagnostics<Owner, M, E, TASK>,
    {
        if !TASK
            && (carrier.queued() >= limits.max_outbound_bytes
                || !carrier.streams().headers().is_ready())
        {
            let mut metadata = mem::ManuallyDrop::new(selected.into_uninit());
            let mut row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
            row.move_to_back(Index::at::<4>());
            return ControlFlow::Continue(());
        }
        let selected = match unsafe {
            guard::<
                Self,
                Q,
                flow::raw::Receiver<'d, C, Infallible, Infallible>,
                Prefix,
                Tag,
                G,
                S,
                O,
                F,
                E,
                Owner,
                M,
                P,
                N,
                TASK,
                LOCAL,
                false,
            >(selected, method, app, ledger, carrier, owner, mode, report)
        } {
            Ok(selected) => selected,
            Err(control) => return control,
        };
        let selected = unsafe {
            project_request::<
                Self,
                Q,
                flow::raw::Receiver<'d, C, Infallible, Infallible>,
                Prefix,
                Tag,
                O,
                N,
            >(selected, next)
        };
        drop(selected.into_uninit());
        ControlFlow::Continue(())
    }

    unsafe fn guard_end<'row, 'value, Q, C, G, S, Tag: Copy, O, F, Owner: Copy, M, P>(
        selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, Self, 9>>, O>,
        method: &Method,
        ready: Tag,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        owner: Owner,
        limits: &server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> (
        ControlFlow<numbers::ErrorCode>,
        ControlTurn<crate::conn::DataBlock>,
    )
    where
        Q: route::Schema<Body = C>,
        Q::Head: request::Read<Q>,
        C: flow::raw::Buffer<'d>,
        G: guard::Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<Owner, stream::Key>>,
    {
        let selected = match unsafe {
            guard::<
                Self,
                Q,
                flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                mem::MaybeUninit<response::Head<'d>>,
                Tag,
                G,
                S,
                O,
                F,
                event::Retirement,
                Owner,
                M,
                P,
                9,
                true,
                false,
                false,
            >(selected, method, app, ledger, carrier, owner, mode, report)
        } {
            Ok(selected) => selected,
            Err(control) => return (control, ControlTurn::idle()),
        };
        let mut selected = unsafe {
            project_request::<
                Self,
                Q,
                flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                mem::MaybeUninit<response::Head<'d>>,
                Tag,
                O,
                9,
            >(selected, ready)
        };
        let metadata = selected.as_mut_ptr();
        let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<incoming::raw::Buffered<
            Tag,
            RequestHead<Q>,
            flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
            mem::MaybeUninit<response::Head<'d>>,
        >>();
        let body = unsafe {
            selected.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                (*pointer.as_ptr()).body
            )))
        };
        let mut row = unsafe { metadata.as_ptr().read() };
        let call = identify(owner, row.key());
        let mut evidence = mode.body(call);
        let body = body.admit(ledger, &mut evidence);
        drop(evidence);
        drop(body.into_uninit());
        row.move_to_back(if carrier.queued() >= limits.max_outbound_bytes {
            Index::at::<4>()
        } else {
            Index::at::<0>()
        });
        if let Some(observer) = mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        (ControlFlow::Continue(()), ControlTurn::idle())
    }

    unsafe fn guard_ready<'row, 'value, Tag: Copy, Q, C, G, Route, S, F, E, O, Owner: Copy, P>(
        selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, Self>>, O>,
        method: &Method,
        ready: Tag,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, E>,
        limits: &server::Config,
        app: &S,
        owner: Owner,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        Q: route::Schema<Body = C>,
        Q::Head: request::Read<Q>,
        C: flow::raw::Buffer<'d>,
        G: guard::Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
        E: event::Evidence,
        P: Diagnostic<Infallible, Owner>,
        Route: manifold::Route<S, Request = Q, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
        for<'v> Q: route::Project<
                'd,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        for<'v> Route: manifold::Invoke<
                'd,
                S,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
    {
        if carrier.queued() >= limits.max_outbound_bytes || !carrier.streams().headers().is_ready()
        {
            let mut metadata = mem::ManuallyDrop::new(selected.into_uninit());
            let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let key = selected.key();
        let selected = match unsafe {
            guard::<
                Self,
                Q,
                flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                (),
                Tag,
                G,
                S,
                O,
                F,
                E,
                Owner,
                _,
                P,
                7,
                false,
                true,
                false,
            >(
                selected,
                method,
                app,
                ledger,
                carrier,
                owner,
                &mut mode::Disabled,
                report,
            )
        } {
            Ok(selected) => selected,
            Err(control) => {
                if let ControlFlow::Break(code) = control {
                    carrier.streams().cancel(key, code);
                }
                return ControlTurn::idle();
            }
        };
        let mut selected = unsafe {
            project_request::<
                Self,
                Q,
                flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                (),
                Tag,
                O,
                7,
            >(selected, ready)
        };
        let metadata = selected.as_mut_ptr();
        let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<incoming::raw::Buffered<
            Tag,
            RequestHead<Q>,
            flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
        >>();
        let body = unsafe {
            selected.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                (*pointer.as_ptr()).body
            )))
        };
        let row = unsafe { metadata.as_ptr().read() };
        let body = body.admit(ledger, &mut credit::Disabled::new());
        let head = unsafe { ptr::addr_of!((*pointer.as_ptr()).head).read() };
        unsafe {
            complete_buffered::<Self, Q, C, Route, S, _, F, E, Owner, _, P, (), 7, true, false>(
                row,
                head,
                body,
                carrier,
                owner,
                app,
                (),
                &mut mode::Disabled,
                report,
            )
        }
    }

    /// # Safety
    /// head and both tags are the parser-selected Duplex schema in I.

    /// # Safety
    /// Both guarded and projected Duplex products belong to this exact carrier.
    unsafe fn guard_duplex<Q, G, S, Tag: Copy, F, Owner: Copy, M, P>(
        requests: &mut Runtime<stream::Key, Self, crate::conn::DataBlock, 9>,
        account: &mut credit::raw::Account,
        key: stream::Key,
        head: ParsedHead<Q>,
        method: &Method,
        length: Option<usize>,
        boundary: Boundary,
        tags: [Tag; 2],
        guarded: [Tag; 2],
        app: &S,
        carrier: &mut Connection<'d, F>,
        owner: Owner,
        limits: &server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        Q: route::Schema,
        Q::Head: request::Read<Q>,
        G: guard::Guard<S>,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<Owner, stream::Key>>,
    {
        account.scope(|mut ledger| {
            let selected = {
                let requests: &mut Records<stream::Key, Self, 9> = requests;
                requests.try_vacant(key, ())
            };
            let mut selected = mem::ManuallyDrop::new(selected);
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let call = identify(owner, key);
            mode.observe(life::Event::HeadAdmitted(call));
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
            let ready = carrier.queued() < limits.max_outbound_bytes
                && carrier.streams().headers().is_ready();
            let mut row = match unsafe { input.as_mut_ptr().as_ptr().read() } {
                Ok((row, ())) => row,
                Err(error) => {
                    drop(input.into_uninit());
                    drop(head);
                    return if ready {
                        Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                    } else {
                        Err(Error::Incoming(error))
                    };
                }
            };
            if !ready {
                drop(input.into_uninit());
                unsafe {
                    response::raw::Duplex::<'d, Tag, _, event::Buf<'d>>::initialize::<
                        Self,
                        F,
                        Owner,
                        M,
                        true,
                    >(
                        row, head, length, boundary, guarded, carrier, limits, mode
                    );
                }
                return Ok(ControlFlow::Continue(()));
            }
            let pointer = row.as_mut_ptr().cast::<mem::MaybeUninit<Self>>();
            let value = unsafe { input.vacate(pointer) };
            let (row, value, head) = match unsafe {
                initial_guard::<Self, Q, G, S, _, F, event::Retirement, Owner, M, P, 9, true>(
                    row,
                    value,
                    head,
                    method,
                    app,
                    &mut ledger,
                    carrier,
                    owner,
                    mode,
                    report,
                )
            } {
                Ok(request) => request,
                Err(control) => return Ok(control),
            };
            drop(value);
            unsafe {
                response::raw::Duplex::<'d, Tag, _, event::Buf<'d>>::initialize::<
                    Self,
                    F,
                    Owner,
                    M,
                    false,
                >(row, head, length, boundary, tags, carrier, limits, mode);
            }
            Ok(ControlFlow::Continue(()))
        })
    }

    unsafe fn check_duplex<'row, 'value, Q, G, S, Tag: Copy, O, F, Owner: Copy, M, P>(
        input: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, Self, 9>>, O>,
        method: &Method,
        app: &S,
        next: Tag,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        owner: Owner,
        limits: &server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> ControlFlow<numbers::ErrorCode>
    where
        Self: Incoming<'d, HeadTag = Tag, BodyTag = Tag, BodyState = State>,
        Q: route::Schema,
        Q::Head: request::Read<Q>,
        G: guard::Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<Owner, stream::Key>>,
    {
        type Next<'d, Tag, Q> = response::raw::Duplex<'d, Tag, RequestHead<Q>, event::Buf<'d>>;
        const {
            assert!(size_of::<Self>() >= size_of::<Next<'d, Tag, Q>>());
            assert!(align_of::<Self>() >= align_of::<Next<'d, Tag, Q>>());
        }
        let input = match unsafe {
            guard::<
                Self,
                Q,
                event::Buf<'d>,
                (),
                Tag,
                G,
                S,
                O,
                F,
                event::Retirement,
                Owner,
                M,
                P,
                9,
                true,
                false,
                true,
            >(input, method, app, ledger, carrier, owner, mode, report)
        } {
            Ok(input) => input,
            Err(control) => return control,
        };
        let mut root = mem::ManuallyDrop::new(input.into_uninit());
        let metadata = root
            .as_mut_ptr()
            .cast::<Entry<'row, stream::Key, Self, 9>>();
        let mut row = unsafe { metadata.as_ptr().read() };
        let target = row.as_mut_ptr().cast::<Next<'d, Tag, Q>>();
        let previous =
            target.cast::<response::raw::Duplex<'d, Tag, ParsedHead<Q>, event::Buf<'d>>>();
        let head = unsafe { ptr::addr_of!((*previous.as_ptr()).head).read() };
        let head = <Q::Head as request::Read<Q>>::project(head);
        let length = unsafe { ptr::addr_of!((*previous.as_ptr()).content_length).read() };
        unsafe {
            ptr::copy(
                ptr::addr_of!((*previous.as_ptr()).body),
                ptr::addr_of_mut!((*target.as_ptr()).body),
                1,
            );
            ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
            ptr::addr_of_mut!((*target.as_ptr()).content_length).write(length);
            ptr::addr_of_mut!((*target.as_ptr()).tag).write(next);
        }
        let call = identify(owner, row.key());
        row.move_to_back(if carrier.queued() >= limits.max_outbound_bytes {
            Index::at::<4>()
        } else {
            Index::at::<0>()
        });
        if let Some(observer) = mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        ControlFlow::Continue(())
    }

    /// # Safety
    /// The selected End case is payload-free and belongs to this admitted stream.
    unsafe fn end<'row, F, C: Copy, M, P>(
        row: entry::raw::Slot<'row, stream::Key, Self, 9, true>,
        carrier: &mut Connection<'d, F>,
        owner: C,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<C, stream::Key>>,
    {
        let key = row.key();
        let call = identify(owner, key);
        let mut writer = match streams::Writer::new(carrier, key) {
            Ok(writer) => writer,
            Err(error) => {
                drop(row.into_uninit());
                let code = error.code();
                respond(mode, call, &error, report);
                reject::<_, _, _, _, true>(carrier, call, code, mode);
                return ControlTurn::idle();
            }
        };
        match writer.send_parts(&[], &[], Boundary::End, streams::Limit::QUANTUM) {
            Ok(ControlFlow::Break(block)) => {
                drop(writer);
                ControlTurn::blocked(block).apply(row)
            }
            Ok(ControlFlow::Continue(_)) => match writer.finish() {
                Ok(()) => {
                    call.retire(mode, life::Outcome::Completed);
                    drop(row.into_uninit());
                    ControlTurn::complete()
                }
                Err(error) => {
                    drop(row.into_uninit());
                    respond(mode, call, &error, report);
                    call.retire(mode, life::Outcome::Rejected);
                    ControlTurn::idle()
                }
            },
            Err(error) => {
                drop(row.into_uninit());
                let code = error.code();
                respond(mode, call, &error, report);
                if let Some(retired) = writer.reset::<event::Retirement>(code) {
                    retired.release(mode, owner, cause::Staging::Reset);
                }
                call.retire(mode, life::Outcome::Rejected);
                ControlTurn::idle()
            }
        }
    }

    /// # Safety
    /// The selected Duplex product and its successor are in this exact request row.
    /// Its Buf belongs to this connection's private ingress Header.
    unsafe fn duplex_ready<
        'row,
        'env,
        Constructor,
        D,
        Tag: Copy,
        Q,
        Route,
        S,
        F,
        Owner: Copy,
        M,
        P,
        const FAMILY: usize,
        const FINISHED: bool,
    >(
        mut row: entry::raw::Slot<'row, stream::Key, Self, 9, true>,
        code_tag: Tag,
        head_tag: Tag,
        duo_tag: Tag,
        app: &'env S,
        carrier: &mut Connection<'d, F>,
        owner: Owner,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        'd: 'env,
        D: duplex::Session<'d>,
        Q: route::Schema,
        <Q as route::Schema>::Body: flow::raw::Buffer<'d>,
        for<'value> Q: route::Project<
                'd,
                &'value mut <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::Ready<'env>,
                Infallible,
            >,
        Route: duplex::Route<'env, S, Request = Q>,
        Route::Session: duplex::Session<'d>,
        Constructor: duplex::Construct<Route::Session, FAMILY, Output = D>,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<Owner, stream::Key>>,
    {
        use sark_core::{duplex, request::Projection, route::Project};
        type Destination<'d, T, D> =
            response::raw::DuplexState<T, input::State<'d, D, event::Buf<'d>>>;
        const {
            assert!(size_of::<Self>() >= size_of::<Destination<'d, Tag, D>>());
            assert!(align_of::<Self>() >= align_of::<Destination<'d, Tag, D>>());
        }
        let pointer =
            row.as_mut_ptr()
                .cast::<response::raw::Duplex<'d, Tag, RequestHead<Q>, event::Buf<'d>>>();
        if matches!(unsafe { (*pointer.as_ptr()).content_length }, Some(1..)) {
            return unsafe {
                response::raw::Duplex::<'d, Tag, RequestHead<Q>, event::Buf<'d>>::reject::<
                    Self,
                    _,
                    _,
                    _,
                    _,
                >(
                    row,
                    Code::BAD_REQUEST,
                    code_tag,
                    carrier,
                    owner,
                    mode,
                    report,
                )
            };
        }
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let session = {
            let view = <Q::Head as Projection<Q>>::borrow::<storage::Bytes>(unsafe {
                &(*pointer.as_ptr()).head
            });
            let mut ready = <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::empty_at(&[]);
            match <Q as Project<
                'd,
                &mut <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::Ready<'env>,
                Infallible,
            >>::try_view(&view, &mut ready)
            {
                Ok(request) => Ok(<Route as duplex::Route<'env, S>>::open::<_, _, Infallible>(
                    request, app,
                )),
                Err(error) => Err(<Q as Project<
                    'd,
                    &mut <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::Ready<'env>,
                    Infallible,
                >>::reject(error)
                .status()),
            }
        };
        let session = match session {
            Ok(session) => session,
            Err(status) => {
                return unsafe {
                    response::raw::Duplex::<'d, Tag, RequestHead<Q>, event::Buf<'d>>::reject::<
                        Self,
                        _,
                        _,
                        _,
                        _,
                    >(row, status, code_tag, carrier, owner, mode, report)
                };
            }
        };
        let key = row.key();
        let target = pointer.cast::<Destination<'d, Tag, D>>();
        unsafe { ptr::addr_of_mut!((*pointer.as_ptr()).head).drop_in_place() };
        let session = <Constructor as duplex::Construct<_, FAMILY>>::construct(session);
        let body = unsafe { ptr::addr_of!((*pointer.as_ptr()).body).read() };
        let value = if FINISHED {
            input::State::finished(session, body)
        } else {
            input::State::open(session, body)
        };
        unsafe {
            target.as_ptr().write(response::raw::DuplexState {
                tag: head_tag,
                input: value,
            });
        }
        if let Err(error) = carrier.streams().headers().prepare(
            key,
            field::Response::new(Code::OK, ()),
            Boundary::More,
        ) {
            let code = response::raw::reported(owner, key, error, mode, report);
            unsafe { target.as_ptr().drop_in_place() };
            drop(row.into_uninit());

            reject::<_, _, _, _, true>(carrier, identify(owner, key), code, mode);
            return ControlTurn::idle();
        }
        unsafe {
            carrier.streams().hold(key);
            response::raw::DuplexState::<Tag, input::State<'d, D, event::Buf<'d>>>::head::<
                Self,
                _,
                _,
                _,
                _,
            >(row, duo_tag, carrier, owner, mode, report)
        }
    }
}

pub trait Diagnostics<C: Copy, M, E: event::Evidence, const TASK: bool>:
    Response<exchange::Id<C, stream::Key>>
{
    type Retained;
    fn failure(
        &mut self,
        mode: &mut M,
        call: exchange::Id<C, stream::Key>,
        error: crate::conn::Error,
    ) -> Self::Retained
    where
        Self: Sized,
        M: life::Mode<C, stream::Key>,
    {
        if TASK {
            respond(mode, call, &error, self);
        }
        self.after(call, error)
    }
    fn after(
        &mut self,
        call: exchange::Id<C, stream::Key>,
        error: crate::conn::Error,
    ) -> Self::Retained;
    fn retired(&mut self, mode: &mut M, owner: C, value: Option<E::Retired>);
}

impl<C, M, P> Diagnostics<C, M, event::Retirement, true> for P
where
    C: Copy,
    M: life::Mode<C, stream::Key>,
    P: Response<exchange::Id<C, stream::Key>>,
{
    type Retained = crate::conn::Error;
    fn after(
        &mut self,
        _: exchange::Id<C, stream::Key>,
        error: crate::conn::Error,
    ) -> crate::conn::Error {
        error
    }
    fn retired(&mut self, mode: &mut M, owner: C, value: Option<event::Retirement>) {
        if let Some(value) = value {
            value.release(mode, owner, cause::Staging::Reset);
        }
    }
}

impl<C: Copy, E: event::Evidence, P> Diagnostics<C, mode::Disabled, E, false> for P
where
    P: Diagnostic<Infallible, C>,
{
    type Retained = ();
    fn after(&mut self, call: exchange::Id<C, stream::Key>, error: crate::conn::Error) {
        use server::app::Error;

        self.diagnostic(call.connection(), Error::Connection(error));
    }
    fn retired(&mut self, _: &mut mode::Disabled, _: C, value: Option<E::Retired>) {
        drop(value);
    }
}

pub trait StreamEnd<'d, C: Copy>: Sized {
    /// # Safety
    /// key names this same registered, initialized, held Body.
    unsafe fn resume(self, key: stream::Key) -> Result<(), (Self, numbers::ErrorCode)>;
    /// # Safety
    /// call names the initialized task in this same Scope and registry.
    unsafe fn cancel<M: life::Mode<C, stream::Key>>(
        self,
        call: exchange::Id<C, stream::Key>,
        mode: &mut M,
    );
}

impl<'d, C: Copy> StreamEnd<'d, C> for Infallible {
    unsafe fn resume(self, _: stream::Key) -> Result<(), (Self, numbers::ErrorCode)> {
        match self {}
    }
    unsafe fn cancel<M: life::Mode<C, stream::Key>>(
        self,
        _: exchange::Id<C, stream::Key>,
        _: &mut M,
    ) {
        match self {}
    }
}

impl<'brand, 'd, ID, Flat> StreamEnd<'d, conn::Id<'d, ID>>
    for (
        Pin<
            &mut Scope<
                'brand,
                schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
            >,
        >,
        &mut Flat::Quotas,
        &mut registry::Table,
        &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
    )
where
    ID: Identity + 'd,
    Flat: task::Storage<'d> + BodyResume<'d, ID>,
{
    unsafe fn resume(mut self, key: stream::Key) -> Result<(), (Self, numbers::ErrorCode)> {
        let Some(task) = self.2.entry(self.3, key) else {
            return Err((self, numbers::ErrorCode::InternalError));
        };
        let mut entries = self.0.as_mut().scope();
        let entry: schedule::raw::Record<
            '_,
            'd,
            Flat,
            server::Target<'d, ID>,
            schedule::raw::Attached<'_, 'd, server::Target<'d, ID>>,
        > = unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((entries.as_mut(), task.task().position()))
        }
        .into();
        unsafe { Flat::resume(entry) };
        Ok(())
    }

    unsafe fn cancel<M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    ) {
        if let Some(task) = self.2.take_stream(self.3, call.stream()) {
            unsafe { task.cancel(self.0, self.1, call, mode) };
        }
    }
}

impl<'slot, 'reg, 'quota, 'd, ID, F, Case, S, Task, const N: usize> StreamEnd<'d, conn::Id<'d, ID>>
    for (
        schedule::raw::Record<
            'slot,
            'd,
            F,
            server::Target<'d, ID>,
            schedule::raw::Attached<'slot, 'd, server::Target<'d, ID>>,
            Case,
        >,
        registry::Entry<'reg, Task>,
        [&'quota mut u32; N],
    )
where
    ID: Identity + 'd,
    Case: schedule::raw::Variant<F, Value = task::Body<Case, S>>,
{
    unsafe fn resume(mut self, _: stream::Key) -> Result<(), (Self, numbers::ErrorCode)> {
        self.0.value().clear_held();
        drop(self.1);
        self.0.wake();
        Ok(())
    }

    unsafe fn cancel<M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    ) {
        self.1.discard();
        let target = self.0.discard();
        for left in self.2 {
            *left += 1;
        }
        if target.unreported() {
            mode.observe(life::Event::TaskCancelled(call));
        }
    }
}

pub trait Stored<'d, C: Copy> {
    type Stream: StreamEnd<'d, C>;
    fn into_stream(self) -> Result<Option<Self::Stream>, numbers::ErrorCode>;
}
impl<'d, C: Copy> Stored<'d, C> for Option<(Infallible, Infallible)> {
    type Stream = Infallible;
    fn into_stream(self) -> Result<Option<Infallible>, numbers::ErrorCode> {
        Ok(None)
    }
}
impl<'d, C: Copy, T: StreamEnd<'d, C>> Stored<'d, C> for Result<Option<T>, numbers::ErrorCode> {
    type Stream = T;
    fn into_stream(self) -> Result<Option<T>, numbers::ErrorCode> {
        self
    }
}

pub struct Output<
    'row,
    'd,
    I: Incoming<'d>,
    const N: usize,
    const LIVE: bool,
    const HEAD: bool,
    const TAGGED: bool,
> {
    row: mem::ManuallyDrop<entry::raw::Slot<'row, stream::Key, I, N, LIVE>>,
    lifetime: PhantomData<&'d ()>,
}

impl<
    'row,
    'd,
    I: Incoming<'d>,
    const N: usize,
    const LIVE: bool,
    const HEAD: bool,
    const TAGGED: bool,
> Output<'row, 'd, I, N, LIVE, HEAD, TAGGED>
{
    pub fn key(&self) -> stream::Key {
        self.row.key()
    }

    fn into_row(self) -> entry::raw::Slot<'row, stream::Key, I, N, LIVE> {
        let mut this = mem::ManuallyDrop::new(self);
        unsafe { mem::ManuallyDrop::take(&mut this.row) }
    }

    pub fn retain(self) -> entry::raw::Slot<'row, stream::Key, I, N, true> {
        // SAFETY: This exclusively held row still contains its initialized output.
        let mut row = self.into_row();
        if !TAGGED {
            unsafe {
                if HEAD {
                    row.as_mut_ptr()
                        .cast::<I::HeadTag>()
                        .as_ptr()
                        .write(I::HEAD);
                } else {
                    row.as_mut_ptr()
                        .cast::<I::BodyTag>()
                        .as_ptr()
                        .write(I::BODY);
                }
            }
        }
        unsafe { row.assume_init() }
    }
}

impl<'d, I: Incoming<'d>, const N: usize, const LIVE: bool, const HEAD: bool, const TAGGED: bool>
    Drop for Output<'_, 'd, I, N, LIVE, HEAD, TAGGED>
{
    fn drop(&mut self) {
        // SAFETY: The exclusive vacancy retains the allocation through native payload Drop.
        let mut vacant = unsafe { mem::ManuallyDrop::take(&mut self.row) }.into_uninit();
        let pointer = vacant.as_mut_ptr();
        unsafe {
            if HEAD {
                response::raw::HeadLayout::<'d, I::HeadTag>::head::<I>(pointer)
                    .as_ptr()
                    .drop_in_place();
            } else {
                let body = pointer
                    .cast::<response::raw::BodyLayout<'d, I::BodyTag, I::BodyState>>()
                    .as_ptr();
                ptr::addr_of_mut!((*body).pending).drop_in_place();
                ptr::addr_of_mut!((*body).state).drop_in_place();
            }
        }
        drop(vacant);
    }
}

impl<'row, 'd, I: Incoming<'d>, const N: usize, const LIVE: bool, const HEAD: bool>
    Output<'row, 'd, I, N, LIVE, HEAD, true>
{
    /// # Safety
    /// The selected complete Head or Body is this exact row's initialized variant.
    pub unsafe fn selected(row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>) -> Self {
        Self {
            row: mem::ManuallyDrop::new(row),
            lifetime: PhantomData,
        }
    }
}

impl<'row, 'd, I: Incoming<'d>, const N: usize, const LIVE: bool>
    Output<'row, 'd, I, N, LIVE, true, false>
{
    /// # Safety
    /// Every previous owner and loan in this original row has ended.
    pub(in crate::server) unsafe fn empty(
        mut row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
        outcome: life::Outcome,
    ) -> Self {
        let dest = unsafe { response::raw::HeadLayout::<I::HeadTag>::head::<I>(row.as_mut_ptr()) };
        let target = response::Head::new(
            unsafe { slot::raw::Vacant::new(&mut *dest.as_ptr().cast::<mem::MaybeUninit<_>>()) },
            State::Complete(outcome),
            response::Count::Pending,
        );
        drop(target.into_uninit());
        unsafe { Self::initialized(row) }
    }

    /// # Safety
    /// The final native Head is initialized; all prior input fields and loans ended.
    pub unsafe fn initialized(row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>) -> Self {
        const {
            assert!(size_of::<I>() >= size_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
            assert!(align_of::<I>() >= align_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
        }
        Self {
            row: mem::ManuallyDrop::new(row),
            lifetime: PhantomData,
        }
    }
}

impl<'row, 'd, I: Incoming<'d>, const N: usize, const LIVE: bool, const TAGGED: bool>
    Output<'row, 'd, I, N, LIVE, true, TAGGED>
{
    fn head(&mut self) -> &mut response::Head<'d> {
        unsafe {
            &mut (*self
                .row
                .as_mut_ptr()
                .cast::<response::raw::HeadLayout<'d, I::HeadTag>>()
                .as_ptr())
            .head
        }
    }

    fn into_body(self) -> Output<'row, 'd, I, N, LIVE, false, false> {
        use response::raw::{BodyLayout, HeadLayout};
        const {
            assert!(!mem::needs_drop::<State>());
            assert!(
                size_of::<HeadLayout<'d, I::HeadTag>>()
                    >= size_of::<BodyLayout<'d, I::BodyTag, I::BodyState>>()
            );
            assert!(
                align_of::<HeadLayout<'d, I::HeadTag>>()
                    >= align_of::<BodyLayout<'d, I::BodyTag, I::BodyState>>()
            );
            assert!(size_of::<I::HeadTag>() == size_of::<I::BodyTag>());
            assert!(align_of::<I::HeadTag>() == align_of::<I::BodyTag>());
            assert!(
                offset_of!(HeadLayout<'d, I::HeadTag>, head)
                    + offset_of!(response::Head<'d>, pending)
                    == offset_of!(BodyLayout<'d, I::BodyTag, I::BodyState>, pending)
            );
            assert!(
                offset_of!(HeadLayout<'d, I::HeadTag>, head)
                    + offset_of!(response::Head<'d>, state)
                    == offset_of!(BodyLayout<'d, I::BodyTag, I::BodyState>, state)
            );
        }
        Output {
            row: mem::ManuallyDrop::new(self.into_row()),
            lifetime: PhantomData,
        }
    }
}

impl<'row, 'd, I: Incoming<'d>, const N: usize, const LIVE: bool, const TAGGED: bool>
    Output<'row, 'd, I, N, LIVE, false, TAGGED>
{
    fn pending(&mut self) -> &mut response::raw::Pending<'d> {
        unsafe {
            let body = self
                .row
                .as_mut_ptr()
                .cast::<response::raw::BodyLayout<'d, I::BodyTag, I::BodyState>>()
                .as_ptr();
            &mut *ptr::addr_of_mut!((*body).pending)
        }
    }

    fn state(&mut self) -> &I::BodyState {
        unsafe {
            let body = self
                .row
                .as_mut_ptr()
                .cast::<response::raw::BodyLayout<'d, I::BodyTag, I::BodyState>>()
                .as_ptr();
            &*ptr::addr_of!((*body).state)
        }
    }
}

pub(in crate::server) unsafe fn head<
    'row,
    'd,
    I,
    F,
    E,
    C: Copy,
    M,
    P,
    T,
    const N: usize,
    const LIVE: bool,
    const TAGGED: bool,
    const TASK: bool,
    const COMMIT: bool,
>(
    mut output: Output<'row, 'd, I, N, LIVE, true, TAGGED>,
    mut writer: streams::Writer<
        '_,
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    progress: Result<ControlFlow<crate::conn::DataBlock>, crate::conn::Error>,
    owner: C,
    end: ControlFlow<life::Outcome, T>,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: Incoming<'d>,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<C, stream::Key, Observer: Transitions>,
    P: Diagnostics<C, M, E, TASK>,
    T: StreamEnd<'d, C>,
{
    let call = identify(owner, output.key());
    match progress {
        Ok(ControlFlow::Break(block)) => {
            drop(writer);
            return ControlTurn::blocked(block).apply(output.retain());
        }
        Err(error) => {
            drop(output);
            if COMMIT {
                let _ = writer.clear();
            }
            let code = error.code();
            let error = report.failure(mode, call, error);
            if let ControlFlow::Continue(task) = end {
                unsafe { task.cancel(call, mode) };
            }
            report.retired(mode, owner, writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            drop(error);
            return ControlTurn::idle();
        }
        Ok(ControlFlow::Continue(())) => {}
    }
    if !output.head().pending.is_empty() {
        if TASK {
            output.head().observe(mode, call);
        }
        return unsafe {
            send::<_, _, _, _, _, _, _, N, LIVE, false, TASK>(
                output.into_body(),
                writer,
                owner,
                end,
                mode,
                report,
            )
        };
    }
    match end {
        ControlFlow::Break(outcome) => {
            let settled = matches!(output.head().count, response::Count::Settled);
            let finished = writer.finish();
            if TASK {
                output.head().observe(mode, call);
            }
            if let Err(error) = finished {
                drop(output);
                let error = report.failure(mode, call, error);
                if TASK {
                    call.retire(mode, life::Outcome::Rejected);
                }
                drop(error);
                return ControlTurn::idle();
            }
            if TASK {
                call.retire(mode, outcome);
            }
            drop(output);
            if TASK && settled {
                ControlTurn::idle()
            } else {
                ControlTurn::complete()
            }
        }
        ControlFlow::Continue(task) => {
            if TASK {
                output.head().observe(mode, call);
            }
            match unsafe { task.resume(call.stream()) } {
                Ok(()) => {
                    drop(writer);
                    drop(output);
                    ControlTurn::idle()
                }
                Err((task, code)) => {
                    drop(output);
                    unsafe { task.cancel(call, mode) };
                    report.retired(mode, owner, writer.reset::<E>(code));
                    call.retire(mode, life::Outcome::Rejected);
                    ControlTurn::idle()
                }
            }
        }
    }
}

pub(in crate::server) unsafe fn send<
    'row,
    'd,
    I,
    F,
    E,
    C: Copy,
    M,
    P,
    T,
    const N: usize,
    const LIVE: bool,
    const TAGGED: bool,
    const TASK: bool,
>(
    mut output: Output<'row, 'd, I, N, LIVE, false, TAGGED>,
    mut writer: streams::Writer<
        '_,
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    owner: C,
    end: ControlFlow<life::Outcome, T>,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: Incoming<'d>,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<C, stream::Key>,
    P: Diagnostics<C, M, E, TASK>,
    T: StreamEnd<'d, C>,
{
    let call = identify(owner, output.key());
    let boundary = match &end {
        ControlFlow::Break(_) => Boundary::End,
        ControlFlow::Continue(_) => Boundary::More,
    };
    let result = writer.send_pending::<TASK, _, _>(
        output.pending(),
        boundary,
        &mut owners::Sink::new(mode, owner),
    );
    match result {
        Ok(ControlFlow::Break(block)) => {
            drop(writer);
            ControlTurn::from_step(DataTurn::Blocked(block), WorkClass::Data).apply(output.retain())
        }
        Ok(ControlFlow::Continue(_)) if !output.pending().is_empty() => {
            drop(writer);
            ControlTurn::from_step(DataTurn::Progress(WorkClass::Data), WorkClass::Data)
                .apply(output.retain())
        }
        Ok(ControlFlow::Continue(_)) => match end {
            ControlFlow::Break(outcome) => {
                let finished = writer.finish();
                drop(output);
                match finished {
                    Ok(()) => {
                        if TASK {
                            call.retire(mode, outcome);
                        }
                        ControlTurn::from_step(DataTurn::Complete, WorkClass::Data)
                    }
                    Err(error) => {
                        let error = report.failure(mode, call, error);
                        if TASK {
                            call.retire(mode, life::Outcome::Rejected);
                        }
                        drop(error);
                        ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
                    }
                }
            }
            ControlFlow::Continue(task) => match unsafe { task.resume(call.stream()) } {
                Ok(()) => {
                    drop(writer);
                    drop(output);
                    ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
                }
                Err((task, code)) => {
                    drop(output);
                    unsafe { task.cancel(call, mode) };
                    report.retired(mode, owner, writer.reset::<E>(code));
                    call.retire(mode, life::Outcome::Rejected);
                    ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
                }
            },
        },
        Err(error) => {
            let code = error.code();
            if TASK {
                respond(mode, call, &error, report);
            }
            let charge = if M::ENABLED {
                output.pending().retention()
            } else {
                hold::Charge::default()
            };
            drop(output);
            if TASK && M::ENABLED {
                owners::Projection::new(mode).apply(Effect::new(
                    call,
                    charge,
                    Change::StagingReleased(cause::Staging::Reset),
                ));
            }
            let error = report.after(call, error);
            if let ControlFlow::Continue(task) = end {
                unsafe { task.cancel(call, mode) };
            }
            report.retired(mode, owner, writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            drop(error);
            ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
        }
    }
}

pub(in crate::server) unsafe fn commit<
    'row,
    'carrier,
    'd,
    I,
    F,
    E,
    C: Copy,
    M,
    P,
    A,
    const N: usize,
    const LIVE: bool,
    const TAGGED: bool,
    const TASK: bool,
>(
    output: Output<'row, 'd, I, N, LIVE, true, TAGGED>,
    prepared: streams::Writer<
        'carrier,
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
        NonNull<Encoded>,
    >,
    stored: A,
    owner: C,
    outcome: life::Outcome,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: Incoming<'d>,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<C, stream::Key, Observer: Transitions>,
    P: Diagnostics<C, M, E, TASK>,
    A: Stored<'d, C>,
{
    let call = identify(owner, output.key());
    let end = match stored.into_stream() {
        Ok(Some(stream)) => {
            mode.observe(life::Event::TaskAdmitted(call));
            ControlFlow::Continue(stream)
        }
        Ok(None) => ControlFlow::Break(outcome),
        Err(code) => {
            let writer = prepared.discard();
            drop(output);
            report.retired(mode, owner, writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            return ControlTurn::idle();
        }
    };
    let (writer, progress) = prepared.commit();
    let progress = progress.map(|step| step.map_break(|_| crate::conn::DataBlock::Egress));
    unsafe {
        head::<_, _, _, _, _, _, _, N, LIVE, TAGGED, TASK, true>(
            output, writer, progress, owner, end, mode, report,
        )
    }
}

/// # Safety
/// The original row owns disjoint head/body fields; head is the sole ManuallyDrop owner and reply its last borrow.
/// LOCAL is true only for Sync with an overlapping live body; other callers own the final prefix.
pub(in crate::server) unsafe fn denied<
    'row,
    'value,
    'reply,
    'd: 'reply,
    I,
    H,
    B,
    R,
    O,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const N: usize,
    const LIVE: bool,
    const TASK: bool,
    const LOCAL: bool,
>(
    mut row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
    head: ptr::NonNull<H>,
    body: credit::raw::Loan<slot::Occupied<'value, B>, O>,
    reply: R,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> ControlFlow<numbers::ErrorCode>
where
    I: Incoming<'d>,
    B: response::raw::Guarded,
    R: dispatch::Response<
            'reply,
            'd,
            (),
            Infallible,
            Kind = dispatch::Sync,
            Stream = dispatch::Never,
        >,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Diagnostics<Owner, M, E, TASK>,
{
    use dispatch::Response;
    const {
        assert!(size_of::<I>() >= size_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
        assert!(align_of::<I>() >= align_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
    }
    let key = row.key();
    let call = identify(owner, key);
    let produced = row
        .as_mut_ptr()
        .cast::<response::raw::HeadLayout<'d, I::HeadTag>>();
    let mut temp = mem::MaybeUninit::uninit();
    let dest: *mut mem::MaybeUninit<response::Head<'d>> = if LOCAL {
        &mut temp
    } else {
        unsafe { ptr::addr_of_mut!((*produced.as_ptr()).head).cast() }
    };
    let mut output = response::Head::new(
        unsafe { slot::raw::Vacant::new(&mut *dest) },
        State::Complete(life::Outcome::Rejected),
        if TASK {
            response::Count::Settled
        } else {
            response::Count::Pending
        },
    );
    let encoder = unsafe {
        response::raw::Encoder::<_, M, (), Owner, true>::new(
            (&mut *carrier, key),
            output.get_mut(),
            None,
            (),
        )
    };
    let done = <R as Response<'reply, 'd, (), Infallible>>::consume(reply, encoder);
    unsafe { head.as_ptr().drop_in_place() };
    let code = 'failed: {
        let prepared = match done {
            Ok(done) => done,
            Err(error) => {
                drop(output);
                let code = error.code();
                drop(report.failure(mode, call, error));
                break 'failed code;
            }
        };
        let prepared = match prepared {
            Ok((prepared, _)) => prepared,
            Err((writer, error)) => {
                drop(output);
                drop(writer);
                let code = error.code();
                drop(report.failure(mode, call, error));
                break 'failed code;
            }
        };
        let (mut writer, progress) = prepared.commit();
        let progress = match progress {
            Ok(progress) => progress,
            Err(error) => {
                drop(output);
                let _ = writer.clear();
                drop(writer);
                let code = error.code();
                drop(report.failure(mode, call, error));
                break 'failed code;
            }
        };
        if let Err(error) = B::release(body, ledger, mode, call) {
            drop(output);
            if let ControlFlow::Break(_) = progress {
                let _ = writer.clear();
            }
            drop(writer);
            drop(row.into_uninit());
            return ControlFlow::Break(payload::Error::Body(body::Error::Credit(error)).code());
        }
        if TASK {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::ResponseReady);
            }
        }
        if LOCAL {
            let value = output.into_inner();
            unsafe { ptr::addr_of_mut!((*produced.as_ptr()).head).write(value) };
        } else {
            drop(output.into_uninit());
        }
        let mut output = unsafe { Output::initialized(row) };
        match progress {
            ControlFlow::Break(_) => {
                drop(writer);
                let mut row = output.retain();
                row.move_to_back(Index::at::<4>());
            }
            ControlFlow::Continue(()) => {
                if TASK {
                    output.head().observe(mode, call);
                }
                if output.head().pending.is_empty() {
                    let finished = writer.finish();
                    drop(output);
                    if let Err(error) = finished {
                        let code = error.code();
                        drop(report.failure(mode, call, error));
                        return ControlFlow::Break(code);
                    }
                    if TASK {
                        call.retire(mode, life::Outcome::Rejected);
                    }
                } else {
                    let body = output.into_body();
                    drop(writer);
                    let mut row = body.retain();
                    row.move_to_back(Index::at::<1>());
                }
            }
        }
        return ControlFlow::Continue(());
    };
    let released = B::release(body, ledger, mode, call);
    drop(row.into_uninit());
    ControlFlow::Break(match released {
        Ok(()) => code,
        Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
    })
}

/// # Safety
/// head points to the sole ManuallyDrop owner borrowed by reply.
/// This unretained Sync path has no allocated row or credited body.
pub(in crate::server) unsafe fn denied_unretained<
    'reply,
    'd: 'reply,
    H,
    R,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const TASK: bool,
>(
    head: ptr::NonNull<H>,
    reply: R,
    carrier: &mut Connection<'d, F, E>,
    key: stream::Key,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> ControlFlow<numbers::ErrorCode>
where
    R: dispatch::Response<
            'reply,
            'd,
            (),
            Infallible,
            Kind = dispatch::Sync,
            Stream = dispatch::Never,
        >,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Diagnostics<Owner, M, E, TASK>,
{
    let call = identify(owner, key);
    let mut temp = mem::MaybeUninit::uninit();
    let mut output = response::Head::new(
        slot::raw::Vacant::new(&mut temp),
        State::Complete(life::Outcome::Rejected),
        response::Count::Pending,
    );
    let encoder = unsafe {
        response::raw::Encoder::<_, M, (), Owner, true>::new(
            (&mut *carrier, key),
            output.get_mut(),
            None,
            (),
        )
    };
    let done = <R as dispatch::Response<'reply, 'd, (), Infallible>>::consume(reply, encoder);
    unsafe { head.as_ptr().drop_in_place() };
    let prepared = match done {
        Ok(done) => done,
        Err(error) => {
            drop(output);
            let code = error.code();
            drop(report.failure(mode, call, error));
            return ControlFlow::Break(code);
        }
    };
    let prepared = match prepared {
        Ok((prepared, _)) => prepared,
        Err((writer, error)) => {
            drop(output);
            drop(writer);
            let code = error.code();
            drop(report.failure(mode, call, error));
            return ControlFlow::Break(code);
        }
    };
    let (mut writer, progress) = prepared.commit();
    match progress {
        Err(error) => {
            drop(output);
            let _ = writer.clear();
            drop(writer);
            let code = error.code();
            drop(report.failure(mode, call, error));
            return ControlFlow::Break(code);
        }
        Ok(ControlFlow::Break(_)) => {
            let _ = writer.clear();
            drop(writer);
            drop(output);
        }
        Ok(ControlFlow::Continue(())) => {
            if output.pending.is_empty() {
                let finished = writer.finish();
                drop(output);
                return match finished {
                    Ok(()) => ControlFlow::Continue(()),
                    Err(error) => {
                        let code = error.code();
                        drop(report.failure(mode, call, error));
                        ControlFlow::Break(code)
                    }
                };
            }
            drop(response::Head::take(output));
            drop(writer);
        }
    }
    ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm)
}

impl<'row, 'd, I: Incoming<'d>, const N: usize> Output<'row, 'd, I, N, true, true, true> {
    /// # Safety
    /// end identifies the same held task, or the completed outcome of this output.
    pub unsafe fn write<F, E, C: Copy, M, P, T, const TASK: bool>(
        mut self,
        carrier: &mut Connection<'d, F, E>,
        owner: C,
        end: ControlFlow<life::Outcome, T>,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        P: Diagnostics<C, M, E, TASK>,
        T: StreamEnd<'d, C>,
    {
        let key = self.key();
        let call = identify(owner, key);
        let (writer, progress) = match streams::Writer::resume(carrier, key) {
            Ok(value) => value,
            Err(error) => {
                drop(self);
                let code = error.code();
                let error = report.failure(mode, call, error);
                if let ControlFlow::Continue(task) = end {
                    unsafe { task.cancel(call, mode) };
                }
                reject::<_, _, _, _, TASK>(carrier, call, code, mode);
                drop(error);
                return ControlTurn::idle();
            }
        };
        let end = if TASK {
            match self.head().state {
                State::Complete(outcome) => ControlFlow::Break(outcome),
                State::Streaming => end,
            }
        } else {
            end
        };
        unsafe {
            head::<_, _, _, _, _, _, _, N, true, true, TASK, false>(
                self, writer, progress, owner, end, mode, report,
            )
        }
    }
}

impl<'row, 'd, I: Incoming<'d>, const N: usize> Output<'row, 'd, I, N, true, false, true> {
    /// # Safety
    /// Body owns its published nonempty Pending; end names the same held task or completed outcome.
    pub unsafe fn write<F, E, C: Copy, M, P, T, const TASK: bool>(
        mut self,
        carrier: &mut Connection<'d, F, E>,
        owner: C,
        end: ControlFlow<life::Outcome, T>,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        P: Diagnostics<C, M, E, TASK>,
        T: StreamEnd<'d, C>,
    {
        let key = self.key();
        let call = identify(owner, key);
        let writer = match streams::Writer::new(carrier, key) {
            Ok(value) => value,
            Err(error) => {
                let code = error.code();
                if TASK {
                    respond(mode, call, &error, report);
                }
                let charge = if TASK && M::ENABLED {
                    self.pending().retention()
                } else {
                    hold::Charge::default()
                };
                drop(self);
                if TASK && M::ENABLED {
                    owners::Projection::new(mode).apply(Effect::new(
                        call,
                        charge,
                        Change::StagingReleased(cause::Staging::Reset),
                    ));
                }
                let error = report.after(call, error);
                if let ControlFlow::Continue(task) = end {
                    unsafe { task.cancel(call, mode) };
                }
                reject::<_, _, _, _, TASK>(carrier, call, code, mode);
                drop(error);
                return ControlTurn::from_step(DataTurn::Idle, WorkClass::Data);
            }
        };
        let end = match I::state(self.state()) {
            State::Complete(outcome) => ControlFlow::Break(outcome),
            State::Streaming => end,
        };
        unsafe {
            send::<_, _, _, _, _, _, _, N, true, true, TASK>(self, writer, owner, end, mode, report)
        }
    }
}

pub(in crate::server) fn reject<
    'd,
    C: Copy,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<C, stream::Key>,
    const TASK: bool,
>(
    carrier: &mut Connection<'d, F, E>,
    call: exchange::Id<C, stream::Key>,
    code: numbers::ErrorCode,
    mode: &mut M,
) {
    if TASK {
        if let Some(retired) = carrier.streams().retire(call.stream(), code) {
            retired.release(mode, call.connection(), cause::Staging::Reset);
        }
        call.retire(mode, life::Outcome::Rejected);
    } else {
        carrier.streams().cancel(call.stream(), code);
    }
}

/// # Safety
/// Every preceding request field and credit loan has ended. The original vacant
/// row owns the complete generated Status destination until publication.

pub(in crate::server) fn rejected(failure: Insert<stream::Key, ()>) -> numbers::ErrorCode {
    match failure {
        Insert::Full { .. } => numbers::ErrorCode::EnhanceYourCalm,
        Insert::Occupied { .. } | Insert::Excluded { .. } => numbers::ErrorCode::InternalError,
    }
}

pub struct Removed<'a, T> {
    pub(in crate::server::task) task: T,
    pub(in crate::server::task) borrow: PhantomData<&'a mut registry::Table>,
}

impl<T> Removed<'_, T> {
    pub fn task(&self) -> &T {
        &self.task
    }
}

impl<'brand, 'd, ID: Identity + 'd> Removed<'_, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>> {
    /// # Safety
    /// This removed task belongs to the initialized scope and its original quotas.
    pub unsafe fn cancel<Flat: task::Storage<'d>, M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self,
        tasks: Pin<
            &mut Scope<
                'brand,
                schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
            >,
        >,
        quotas: &mut Flat::Quotas,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    ) {
        let target = {
            let mut tasks = tasks;
            let mut entries = tasks.as_mut().scope();
            let entry = unsafe {
                depot::raw::Proof::<_, Initialized<()>>::new((
                    entries.as_mut(),
                    self.task.position(),
                ))
            }
            .into();
            let target = Flat::cancel(entry, quotas);
            drop(self);
            target
        };
        if target.unreported() {
            mode.observe(life::Event::TaskCancelled(call));
        }
    }
}

/// # Safety
/// The original row owns its final output and input loans; completed head/value are disjoint or moved before overlap.
/// Work and idle-header admissions retain this connection loan.
pub(in crate::server) unsafe fn execute<
    'row,
    'd,
    I,
    Q,
    C,
    Route,
    S,
    H,
    V,
    F,
    E,
    Owner: Copy,
    M,
    P,
    A,
    const N: usize,
    const LIVE: bool,
    const TASK: bool,
>(
    mut row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
    head: H,
    mut value: V,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    app: &S,
    storage: A,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: Incoming<'d>,
    Q: route::Schema<Body = C>,
    C: flow::raw::Buffer<'d>,
    H: Borrow<RequestHead<Q>>,
    V: BorrowMut<<C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>>,
    Route: manifold::Route<S, Request = Q>,
    for<'v> Q: route::Project<
            'd,
            &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    for<'v> Route: manifold::Invoke<
            'd,
            S,
            &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Diagnostics<Owner, M, E, TASK>,
    A: StreamSlot<Route::Stream<'d>>,
    A::Owner: Stored<'d, Owner>,
{
    use sark_core::{manifold::Invoke, request::Projection, route::Project};
    const {
        assert!(size_of::<I>() >= size_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
        assert!(align_of::<I>() >= align_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
    }
    let key = row.key();
    let call = identify(owner, key);
    let dest = unsafe { response::raw::HeadLayout::<I::HeadTag>::head::<I>(row.as_mut_ptr()) };
    let mut target = response::Head::new(
        unsafe { slot::raw::Vacant::new(&mut *dest.as_ptr().cast::<mem::MaybeUninit<_>>()) },
        State::Complete(life::Outcome::Completed),
        response::Count::Pending,
    );
    let encoder = unsafe {
        response::raw::Encoder::<_, M, _, Owner, true>::new(
            (&mut *carrier, key),
            target.get_mut(),
            None,
            storage,
        )
    };
    let done = 'project: {
        let view = <Q::Head as Projection<Q>>::borrow::<storage::Bytes>(Borrow::borrow(&head));
        let error = match <Q as Project<
            'd,
            &mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >>::try_view(&view, BorrowMut::borrow_mut(&mut value))
        {
            Ok(request) => {
                break 'project <_ as dispatch::Response<'_, 'd, Route, Infallible>>::consume(
                    <Route as Invoke<
                        'd,
                        S,
                        &mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                        Infallible,
                    >>::invoke(request, app),
                    encoder,
                );
            }
            Err(error) => error,
        };
        drop(encoder);
        drop(view);
        if TASK {
            drop(head);
            drop(error);
            drop(value);
            drop(target);
            drop(row.into_uninit());
        } else {
            let vacant = row.into_uninit();
            drop(head);
            drop(error);
            drop(value);
            drop(target);
            drop(vacant);
        }
        reject::<_, _, _, _, TASK>(carrier, call, numbers::ErrorCode::InternalError, mode);
        return ControlTurn::idle();
    };
    drop(head);
    drop(value);
    drop(target.into_uninit());
    let output = unsafe { Output::initialized(row) };
    let (prepared, stored) = match done {
        Ok(Ok(parts)) => parts,
        Ok(Err((writer, error))) => {
            return unsafe {
                self::head::<_, _, _, _, _, _, Infallible, N, LIVE, false, TASK, false>(
                    output,
                    writer,
                    Err(error),
                    owner,
                    ControlFlow::Break(life::Outcome::Completed),
                    mode,
                    report,
                )
            };
        }
        Err(error) => {
            drop(output);
            let code = error.code();
            let error = report.failure(mode, call, error);
            reject::<_, _, _, _, TASK>(carrier, call, code, mode);
            drop(error);
            return ControlTurn::idle();
        }
    };
    unsafe {
        commit::<_, _, _, _, _, _, _, N, LIVE, false, TASK>(
            output,
            prepared,
            stored,
            owner,
            life::Outcome::Completed,
            mode,
            report,
        )
    }
}

/// # Safety
/// Input fields are the original disjoint prefix layout when TASK, or are
/// moved before the output overlaps them when !TASK. The output is admitted.
unsafe fn complete_buffered<
    'row,
    'value,
    'd,
    I,
    Q,
    C,
    Route,
    S,
    H,
    F,
    E,
    Owner: Copy,
    M,
    P,
    A,
    const N: usize,
    const LIVE: bool,
    const TASK: bool,
>(
    row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
    head: H,
    body: slot::Occupied<
        'value,
        flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered, C::Parts>,
    >,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    app: &S,
    storage: A,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: Incoming<'d>,
    Q: route::Schema<Body = C>,
    C: flow::raw::Buffer<'d>,
    H: Borrow<RequestHead<Q>>,
    Route: manifold::Route<S, Request = Q>,
    for<'v> Q: route::Project<
            'd,
            &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    for<'v> Route: manifold::Invoke<
            'd,
            S,
            &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Diagnostics<Owner, M, E, TASK>,
    A: StreamSlot<Route::Stream<'d>>,
    A::Owner: Stored<'d, Owner>,
{
    let call = identify(owner, row.key());
    let value = match flow::raw::Receiver::complete(body) {
        Ok(value) => value,
        Err(rejected) => {
            let (body, _error) = rejected.into_parts();
            let code = ErrorCode::RefusedStream;
            if TASK {
                drop(head);
                drop(body);
                drop(row.into_uninit());
            } else {
                let vacant = row.into_uninit();
                drop(head);
                drop(body);
                drop(vacant);
            }
            drop(storage);
            reject::<_, _, _, _, TASK>(carrier, call, code, mode);
            return ControlTurn::idle();
        }
    };
    if TASK {
        unsafe {
            execute::<I, Q, C, Route, S, _, _, F, E, Owner, M, P, A, N, LIVE, TASK>(
                row, head, value, carrier, owner, app, storage, mode, report,
            )
        }
    } else {
        let value: <C as flow::raw::Buffer<'d>>::Output<Infallible, Infallible> = value.into();
        unsafe {
            execute::<I, Q, C, Route, S, _, _, F, E, Owner, M, P, A, N, LIVE, TASK>(
                row, head, value, carrier, owner, app, storage, mode, report,
            )
        }
    }
}

unsafe fn start_buffered<
    'row,
    'value,
    'turn,
    'd,
    I,
    Tag: Copy,
    Prefix,
    Q,
    C,
    Route,
    S,
    F,
    E,
    O,
    Owner: Copy,
    M,
    P,
    A,
    const N: usize,
    const TASK: bool,
>(
    row: Vacancy<'row, stream::Key, I, N>,
    mut vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    head: RequestHead<Q>,
    start: admit::Start,
    [open_tag, ready]: [Tag; 2],
    ledger: &mut credit::raw::Ledger<'_, O>,
    run: Option<app::Lease<'turn, 'd>>,
    limits: &server::Config,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    app: &S,
    storage: A,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: Incoming<'d>,
    Q: route::Schema<Body = C>,
    C: flow::raw::Buffer<'d>,
    O: credit::Origin,
    Route: manifold::Route<S, Request = Q>,
    for<'v> Q: route::Project<
            'd,
            &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    for<'v> Route: manifold::Invoke<
            'd,
            S,
            &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Diagnostics<Owner, M, E, TASK>,
    A: StreamSlot<Route::Stream<'d>>,
    A::Owner: Stored<'d, Owner>,
{
    const {
        assert!(
            size_of::<I>()
                >= size_of::<
                    incoming::raw::Buffered<
                        Tag,
                        RequestHead<Q>,
                        flow::raw::Receiver<
                            'd,
                            C,
                            Infallible,
                            Infallible,
                            admit::Buffered,
                            C::Parts,
                        >,
                        Prefix,
                    >,
                >()
        );
        assert!(
            align_of::<I>()
                >= align_of::<
                    incoming::raw::Buffered<
                        Tag,
                        RequestHead<Q>,
                        flow::raw::Receiver<
                            'd,
                            C,
                            Infallible,
                            Infallible,
                            admit::Buffered,
                            C::Parts,
                        >,
                        Prefix,
                    >,
                >()
        );
        assert!(
            offset_of!(incoming::raw::Buffered<Tag,RequestHead<Q>,flow::raw::Receiver<'d,C,Infallible,Infallible,admit::Buffered>,Prefix>,body)
                == offset_of!(incoming::raw::Buffered<Tag,RequestHead<Q>,flow::raw::Receiver<'d,C,Infallible,Infallible,admit::Buffered,C::Parts>,Prefix>,body)
        );
        if TASK {
            assert!(size_of::<Prefix>() == size_of::<response::Head<'d>>());
            assert!(align_of::<Prefix>() == align_of::<response::Head<'d>>());
            assert!(
                offset_of!(incoming::raw::Buffered<Tag,RequestHead<Q>,flow::raw::Receiver<'d,C,Infallible,Infallible>,Prefix>,prefix)
                    == offset_of!(response::raw::HeadLayout<'d, I::HeadTag>, head)
            );
        } else {
            assert!(size_of::<Prefix>() == 0);
        }
    }
    let target = vacant.as_mut_ptr().cast::<incoming::raw::Buffered<
        Tag,
        RequestHead<Q>,
        flow::raw::Receiver<'d, C, Infallible, Infallible>,
        Prefix,
    >>();
    let body = match unsafe {
        incoming::raw::Buffered::<
            Tag,
            RequestHead<Q>,
            flow::raw::Receiver<'d, C, Infallible, Infallible>,
            Prefix,
        >::start(vacant.reborrow(), start)
    } {
        ControlFlow::Continue(body) => {
            drop(body.into_uninit());
            unsafe {
                ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
                ptr::addr_of_mut!((*target.as_ptr()).tag).write(open_tag);
            }
            drop(unsafe { row.assume_init() });
            drop(run);
            drop(storage);
            return ControlTurn::idle();
        }
        ControlFlow::Break(body) => body,
    };
    let call = identify(owner, row.key());
    let mut evidence = mode.body(call);
    let body = body.admit(ledger, &mut evidence);
    credit::Mutation::BuildReady.record(&mut evidence);
    drop(evidence);
    if carrier.queued() < limits.max_outbound_bytes && carrier.streams().headers().is_ready() {
        if let Some(run) = run {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::ResponseReady);
            }
            let _permit = run.commit();
            return unsafe {
                complete_buffered::<I, Q, C, Route, S, _, F, E, Owner, M, P, A, N, false, TASK>(
                    row, head, body, carrier, owner, app, storage, mode, report,
                )
            };
        }
    }
    drop(run);
    drop(body.into_uninit());
    let target = target.cast::<incoming::raw::Buffered<
        Tag,
        RequestHead<Q>,
        flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered, C::Parts>,
        Prefix,
    >>();
    unsafe {
        ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
        ptr::addr_of_mut!((*target.as_ptr()).tag).write(ready);
    }
    let mut row = unsafe { row.assume_init() };
    row.move_to_back(if carrier.queued() >= limits.max_outbound_bytes {
        Index::at::<4>()
    } else {
        Index::at::<0>()
    });
    if let Some(observer) = mode.observer() {
        Transitions::transition(observer, call.stream(), Transition::ResponseReady);
    }
    drop(storage);
    ControlTurn::idle()
}

/// # Safety
/// The single original row has the selected Buffered<Tag,ParsedHead<Q>,B,Prefix>.
/// Prefix is () for Sync or the existing uninitialized disjoint output for TASK.
pub(in crate::server) unsafe fn guard<
    'row,
    'value,
    'd,
    I,
    Q,
    B,
    Prefix,
    Tag: Copy,
    G,
    S,
    O,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const N: usize,
    const TASK: bool,
    const LOCAL: bool,
    const DUPLEX: bool,
>(
    selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, N>>, O>,
    method: &Method,
    app: &S,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> Result<
    credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, N>>, O>,
    ControlFlow<numbers::ErrorCode>,
>
where
    I: Incoming<'d>,
    Q: route::Schema,
    Q::Head: request::Read<Q>,
    B: response::raw::Guarded,
    G: guard::Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Diagnostics<Owner, M, E, TASK>,
{
    let mut root = mem::ManuallyDrop::new(selected.into_uninit());
    let mut loan = root.reborrow();
    let metadata = loan.as_mut_ptr().cast::<Entry<'row, stream::Key, I, N>>();
    let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
    let (head, body) = if DUPLEX {
        let product = pointer.cast::<response::raw::Duplex<'d, Tag, ParsedHead<Q>, B>>();
        unsafe {
            (
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).head)),
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).body)),
            )
        }
    } else {
        let product = pointer.cast::<incoming::raw::Buffered<Tag, ParsedHead<Q>, B, Prefix>>();
        unsafe {
            (
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).head)),
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).body)),
            )
        }
    };
    let body = unsafe { loan.project(body).into_slot() };
    let head = unsafe {
        slot::raw::Vacant::new(&mut *head.as_ptr().cast::<mem::MaybeUninit<ParsedHead<Q>>>())
            .assume_init()
    };
    let mut head = mem::ManuallyDrop::new(head);
    let head_ptr = NonNull::from(&mut *head);
    'checked: {
        let borrowed = head.owner().borrow();
        let guarded = guard::Head::from_parts(
            method,
            borrowed.form(),
            Some(borrowed.path()),
            borrowed.authority(),
        );
        let reply = match G::check::<Infallible>(guarded, app) {
            ControlFlow::Continue(()) => break 'checked,
            ControlFlow::Break(reply) => reply,
        };
        let row = unsafe { metadata.as_ptr().read() };
        return Err(unsafe {
            denied::<_, _, _, _, _, _, _, _, _, _, N, true, TASK, LOCAL>(
                row, head_ptr, body, reply, ledger, carrier, owner, mode, report,
            )
        });
    }
    drop(mem::ManuallyDrop::into_inner(head).into_uninit());
    drop(body.into_uninit());
    let mut root = mem::ManuallyDrop::into_inner(root);
    let metadata = root.as_mut_ptr().cast::<Entry<'row, stream::Key, I, N>>();
    Ok(unsafe { root.project(metadata) })
}

/// # Safety
/// The two tags name the original Buffered products in this row.
/// Prefix is () or MaybeUninit<Head>; neither contains an initialized value.
unsafe fn initialize_buffered<'row, 'value, 'd, I, Tag: Copy, H, Prefix, C, O, const N: usize>(
    row: Vacancy<'row, stream::Key, I, N>,
    mut vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    head: H,
    start: admit::Start,
    [open, finished]: [Tag; 2],
    lane: Index<N>,
) where
    C: flow::raw::Buffer<'d>,
    O: credit::Origin,
{
    let target = vacant.as_mut_ptr().cast::<incoming::raw::Buffered<
        Tag,
        H,
        flow::raw::Receiver<'d, C, Infallible, Infallible>,
        Prefix,
    >>();
    let tag = match unsafe {
        incoming::raw::Buffered::<
            Tag,
            H,
            flow::raw::Receiver<'d, C, Infallible, Infallible>,
            Prefix,
        >::start(vacant.reborrow(), start)
    } {
        ControlFlow::Continue(body) => {
            drop(body.into_uninit());
            open
        }
        ControlFlow::Break(body) => {
            drop(body.into_uninit());
            finished
        }
    };
    unsafe {
        ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
        ptr::addr_of_mut!((*target.as_ptr()).tag).write(tag);
    }
    drop(vacant);
    unsafe { row.assume_init() }.move_to_back(lane);
}

unsafe fn initial_guard<
    'row,
    'value,
    'd,
    I,
    Q,
    G,
    S,
    O,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const N: usize,
    const TASK: bool,
>(
    row: Vacancy<'row, stream::Key, I, N>,
    vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    head: ParsedHead<Q>,
    method: &Method,
    app: &S,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> Result<
    (
        Vacancy<'row, stream::Key, I, N>,
        credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
        RequestHead<Q>,
    ),
    ControlFlow<numbers::ErrorCode>,
>
where
    I: Incoming<'d>,
    Q: route::Schema,
    Q::Head: request::Read<Q>,
    G: guard::Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Diagnostics<Owner, M, E, TASK>,
{
    let mut head = mem::ManuallyDrop::new(head);
    let head_ptr = NonNull::from(&mut *head);
    'checked: {
        let borrowed = head.owner().borrow();
        let check = guard::Head::from_parts(
            method,
            borrowed.form(),
            Some(borrowed.path()),
            borrowed.authority(),
        );
        let reply = match G::check::<Infallible>(check, app) {
            ControlFlow::Continue(()) => break 'checked,
            ControlFlow::Break(reply) => reply,
        };
        let mut vacant = mem::ManuallyDrop::new(vacant);
        let mut loan = vacant.reborrow();
        let unit = loan.as_mut_ptr().cast::<()>();
        let body = unsafe { loan.project(unit).into_slot() };
        return Err(unsafe {
            denied::<_, _, _, _, _, _, _, _, _, _, N, false, TASK, false>(
                row, head_ptr, body, reply, ledger, carrier, owner, mode, report,
            )
        });
    }
    let head = mem::ManuallyDrop::into_inner(head);
    let head = <Q::Head as request::Read<Q>>::project(head);
    Ok((row, vacant, head))
}

unsafe fn project_request<'row, 'value, 'd, I, Q, B, Prefix, Tag: Copy, O, const N: usize>(
    mut selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, N>>, O>,
    next: Tag,
) -> credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, N>>, O>
where
    Q: route::Schema,
    Q::Head: request::Read<Q>,
    O: credit::Origin,
{
    const {
        assert!(
            size_of::<I>() >= size_of::<incoming::raw::Buffered<Tag, RequestHead<Q>, B, Prefix>>()
        );
        assert!(
            align_of::<I>()
                >= align_of::<incoming::raw::Buffered<Tag, RequestHead<Q>, B, Prefix>>()
        );
        assert!(
            offset_of!(incoming::raw::Buffered<Tag,ParsedHead<Q>,B,Prefix>,prefix)
                == offset_of!(incoming::raw::Buffered<Tag,RequestHead<Q>,B,Prefix>,prefix)
        );
    }
    let metadata = selected.as_mut_ptr();
    let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
    let old = pointer.cast::<incoming::raw::Buffered<Tag, ParsedHead<Q>, B, Prefix>>();
    let target = pointer.cast::<incoming::raw::Buffered<Tag, RequestHead<Q>, B, Prefix>>();
    let head = unsafe { ptr::addr_of!((*old.as_ptr()).head).read() };
    let head = <Q::Head as request::Read<Q>>::project(head);
    unsafe {
        ptr::copy(
            ptr::addr_of!((*old.as_ptr()).body),
            ptr::addr_of_mut!((*target.as_ptr()).body),
            1,
        );
        ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
        ptr::addr_of_mut!((*target.as_ptr()).tag).write(next);
    }
    selected
}

unsafe fn admit<
    'row,
    'task,
    'brand,
    'env,
    'd,
    ID,
    I,
    Request,
    Flat,
    Case,
    Future,
    S,
    K,
    F,
    M,
    const TOTAL: usize,
    const INDEX: usize,
    const QUOTA: usize,
    const LIVE: bool,
>(
    row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    request: Request,
    id: Id<'d>,
    carrier: &mut Connection<'d, F>,
    owner: conn::Id<'d, ID>,
    parent: Target<'d>,
    registry: &mut registry::Table,
    index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
    tasks: Pin<
        &'task mut Scope<
            'brand,
            schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
        >,
    >,
    quotas: &mut [u32; TOTAL],
    tag: Case,
    maker: &K,
    app: &&'env S,
    timer: &Timer<'d>,
    mode: &mut M,
) -> ControlTurn<crate::conn::DataBlock>
where
    'd: 'env,
    ID: Identity + 'd,
    Flat: task::Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>,
    Future: Fiber<'d>,
    K: Copy + FnOnce((Request, &'env S, Timer<'d>)) -> Future,
    F: rules::Policy,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
{
    use dope::core::driver::schedule::ready::task::Error;

    const {
        assert!(QUOTA <= 1);
        assert!(QUOTA == 0 || INDEX < TOTAL);
    }
    let key = row.key();
    let call = identify(owner, key);
    if let Some(observer) = mode.observer() {
        Transitions::transition(observer, call.stream(), Transition::HandlerStarted);
    }
    let binding = match registry.vacant(index, key) {
        Ok(binding) => binding,
        Err(error) => {
            reset::<ID, Flat, _, _>(
                carrier,
                owner,
                key,
                error.code(),
                registry,
                index,
                tasks,
                quotas,
                mode,
            );
            drop(request);
            drop(row.into_uninit());
            return ControlTurn::idle();
        }
    };
    let admitted = if QUOTA != 0 && quotas[INDEX] == 0 {
        Err(queue::Error::Task(Error::Capacity {
            requested: NonZero::<usize>::MIN,
            available: 0,
        }))
    } else {
        tasks
            .scope()
            .into_admit(owner::Owner::from(owner), parent.into())
    };
    match admitted {
        Ok(admitted) => {
            let target = binding.target();
            let (id, state) = admitted.start(tag, *maker, (request, *app, *timer), id, target);
            Return::return_item(state, ());
            if QUOTA != 0 {
                quotas[INDEX] -= 1;
            }
            drop(binding.insert(id));
            mode.observe(life::Event::TaskAdmitted(call));
        }
        Err(error) => {
            drop(request);
            drop(binding);
            let code = ErrorCode::from(task::Error::Admission(error).rejection());
            reject::<_, _, _, _, true>(carrier, call, code, mode);
        }
    }
    drop(row.into_uninit());
    ControlTurn::idle()
}

fn reset<'brand, 'd, ID, Flat, F, M>(
    carrier: &mut Connection<'d, F>,
    owner: conn::Id<'d, ID>,
    key: stream::Key,
    code: numbers::ErrorCode,
    registry: &mut registry::Table,
    index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
    tasks: Pin<
        &mut Scope<
            'brand,
            schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
        >,
    >,
    quotas: &mut Flat::Quotas,
    mode: &mut M,
) where
    ID: Identity + 'd,
    F: rules::Policy,
    Flat: task::Storage<'d>,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
{
    let call = identify(owner, key);
    response::raw::retire::<_, _, _, _, true, false>(carrier, owner, key, mode, code);
    if let Some(task) = registry.take_stream(index, key) {
        unsafe { task.cancel::<Flat, M>(tasks, quotas, call, mode) };
    }
    call.retire(mode, life::Outcome::Rejected);
}

unsafe fn release_request<'row, 'value, 'd, I, B, O, Owner: Copy, M, const LIVE: bool>(
    row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    value: credit::raw::Loan<slot::Occupied<'value, B>, O>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    owner: Owner,
    mode: &mut M,
) -> Result<(), credit::Error>
where
    B: body::Release,
    O: credit::Origin,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
{
    let call = identify(owner, row.key());
    let vacant = row.into_uninit();
    let result = value.release().try_abandon(ledger, &mut mode.body(call));
    drop(vacant);
    result
}

unsafe fn open_result<'row, 'value, 'brand, 'd, ID, I, Flat, C, B, O, F, M, const LIVE: bool>(
    row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    value: credit::raw::Loan<slot::Occupied<'value, B>, O>,
    progress: Poll<Result<(), C::Error>>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F>,
    owner: conn::Id<'d, ID>,
    registry: &mut registry::Table,
    index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
    tasks: Pin<
        &mut Scope<
            'brand,
            schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
        >,
    >,
    quotas: &mut Flat::Quotas,
    mode: &mut M,
) where
    ID: Identity + 'd,
    O: credit::Origin,
    B: body::Release,
    C: flow::raw::Codec<'d>,
    F: rules::Policy,
    Flat: task::Storage<'d>,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
{
    match progress {
        Poll::Pending => {
            drop(value.into_uninit());
            let mut row = unsafe { row.assume_init() };
            row.move_to_back(Index::at::<7>());
        }
        Poll::Ready(Ok(())) => {
            drop(value.into_uninit());
            unsafe { row.assume_init() }.unlink::<false>();
        }
        Poll::Ready(Err(error)) => {
            let key = row.key();
            M::diagnostic(mode, &error);
            let code = ErrorCode::from(C::reject(&error));
            let code = match unsafe { release_request(row, value, ledger, owner, mode) } {
                Ok(()) => code,
                Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
            };
            reset::<ID, Flat, _, _>(
                carrier, owner, key, code, registry, index, tasks, quotas, mode,
            );
            drop(error);
        }
    }
}

unsafe fn start_async<
    'row,
    'value,
    'task,
    'brand,
    'env,
    'd,
    ID,
    I,
    Q,
    C,
    Tag: Copy,
    O,
    Flat,
    Case,
    Future,
    S,
    K,
    F,
    M,
    P,
    const TOTAL: usize,
    const INDEX: usize,
    const QUOTA: usize,
>(
    row: Vacancy<'row, stream::Key, I, 9>,
    mut vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    fields: Q::Fields,
    id: Id<'d>,
    start: admit::Start,
    [open_tag, done_tag, code_tag]: [Tag; 3],
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F>,
    registry: &mut registry::Table,
    index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
    tasks: Pin<
        &'task mut Scope<
            'brand,
            schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
        >,
    >,
    quotas: &mut [u32; TOTAL],
    tag: Case,
    maker: &K,
    app: &&'env S,
    timer: &Timer<'d>,
    turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    limits: &server::Config,
) -> ControlTurn<crate::conn::DataBlock>
where
    'd: 'env,
    ID: Identity + 'd,
    I: Incoming<'d>,
    O: credit::Origin,
    Q: route::Own<'d, Infallible, Infallible, Codec = C>,
    C: flow::raw::Codec<'d>,
    Flat: task::Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>,
    Future: Fiber<'d>,
    K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
    F: rules::Policy,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
{
    let result = {
        let result = unsafe {
            Product::<'d, Tag, Q, admit::Open>::initialize(
                &mut vacant,
                fields,
                id,
                start,
                [open_tag, done_tag],
            )
        };
        match result {
            Ok(ControlFlow::Continue(value)) => {
                drop(value.into_uninit());
                Ok(())
            }
            Ok(ControlFlow::Break(value)) => {
                return unsafe {
                    turn.finished::<
                        I,
                        Q,
                        C,
                        Tag,
                        O,
                        Flat,
                        Case,
                        Future,
                        S,
                        K,
                        F,
                        TOTAL,
                        INDEX,
                        QUOTA,
                        false,
                    >(
                        row,
                        value,
                        ledger,
                        body::DEFAULT_BUILD_STEP_BUDGET,
                        carrier,
                        registry,
                        index,
                        tasks,
                        quotas,
                        tag,
                        maker,
                        app,
                        timer,
                    )
                };
            }
            Err(error) => Err(error),
        }
    };
    drop(vacant);
    match result {
        Ok(()) => drop(unsafe { row.assume_init() }),
        Err(error) => unsafe {
            response::raw::Status::<Tag>::install::<I, conn::Id<'d, ID>, _, _, _, 9, true>(
                row,
                code_tag,
                error.status(),
                carrier,
                limits.max_outbound_bytes,
                turn.mode,
            )
        },
    }
    ControlTurn::idle()
}

unsafe fn seed_request<
    'row,
    'value,
    'd,
    I,
    Q,
    C,
    G,
    S,
    Tag: Copy,
    O,
    F,
    Owner: Copy,
    M,
    P,
    const FINISHED: bool,
>(
    selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, 9>>, O>,
    method: &Method,
    app: &S,
    ids: &Seq<'d>,
    recv: Tag,
    code_tag: Tag,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F>,
    owner: Owner,
    limits: &server::Config,
    mode: &mut M,
    report: &mut P,
) -> Result<
    Option<credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, 9>>, O>>,
    numbers::ErrorCode,
>
where
    I: Incoming<'d>,
    Q: route::Own<'d, Infallible, Infallible, Codec = C>,
    Q::Head: request::Read<Q>,
    C: flow::raw::Codec<'d>,
    C::SeedError: Into<BranchError<C::InitError, C::JoinError>>,
    G: guard::Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<Owner, stream::Key>>,
{
    const {
        assert!(size_of::<I>() >= size_of::<Product<'d, Tag, Q, admit::Open>>());
        assert!(align_of::<I>() >= align_of::<Product<'d, Tag, Q, admit::Open>>());
        assert!(size_of::<I>() >= size_of::<Product<'d, Tag, Q, admit::Finished>>());
        assert!(align_of::<I>() >= align_of::<Product<'d, Tag, Q, admit::Finished>>());
        assert!(
            offset_of!(Product<'d, Tag, Q, admit::Open>, head)
                == offset_of!(Product<'d, Tag, Q, admit::Finished>, head)
        );
        assert!(
            offset_of!(Product<'d, Tag, Q, admit::Open>, prefix)
                == offset_of!(Product<'d, Tag, Q, admit::Finished>, prefix)
        );
    }
    let selected = if FINISHED {
        unsafe {
            guard::<
                I,
                Q,
                flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible, admit::Buffered>,
                mem::MaybeUninit<response::Head<'d>>,
                Tag,
                G,
                S,
                O,
                F,
                event::Retirement,
                Owner,
                M,
                P,
                9,
                true,
                false,
                false,
            >(selected, method, app, ledger, carrier, owner, mode, report)
        }
    } else {
        unsafe {
            guard::<
                I,
                Q,
                flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible>,
                mem::MaybeUninit<response::Head<'d>>,
                Tag,
                G,
                S,
                O,
                F,
                event::Retirement,
                Owner,
                M,
                P,
                9,
                true,
                false,
                false,
            >(selected, method, app, ledger, carrier, owner, mode, report)
        }
    };
    let selected = match selected {
        Ok(selected) => selected,
        Err(ControlFlow::Continue(())) => return Ok(None),
        Err(ControlFlow::Break(code)) => return Err(code),
    };
    let mut root = mem::ManuallyDrop::new(selected.into_uninit());
    let metadata = root.as_mut_ptr().cast::<Entry<'row, stream::Key, I, 9>>();
    let base = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
    let call = identify(owner, unsafe { (*metadata.as_ptr()).key() });
    let previous = base.cast::<incoming::raw::Buffered<
        Tag,
        ParsedHead<Q>,
        flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible>,
        mem::MaybeUninit<response::Head<'d>>,
    >>();
    let head = unsafe { ptr::addr_of!((*previous.as_ptr()).head).read() };
    let head = <Q::Head as request::Read<Q>>::project(head);
    let id = match ids.try_next() {
        Ok(id) => id,
        Err(_) => {
            drop(head);
            let released = if FINISHED {
                let loan = root.reborrow();
                let previous = base.cast::<incoming::raw::Buffered<
                    Tag,
                    ParsedHead<Q>,
                    flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible, admit::Buffered>,
                    mem::MaybeUninit<response::Head<'d>>,
                >>();
                let body = unsafe {
                    loan.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                        (*previous.as_ptr()).body
                    )))
                    .into_slot()
                };
                body.release().try_abandon(ledger, &mut mode.body(call))
            } else {
                let loan = root.reborrow();
                let body = unsafe {
                    loan.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                        (*previous.as_ptr()).body
                    )))
                    .into_slot()
                };
                body.release().try_abandon(ledger, &mut mode.body(call))
            };
            let row = unsafe {
                root.as_mut_ptr()
                    .cast::<Entry<'row, stream::Key, I, 9>>()
                    .as_ptr()
                    .read()
            };
            drop(row.into_uninit());
            return Err(match released {
                Ok(()) => numbers::ErrorCode::RefusedStream,
                Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
            });
        }
    };
    let fields = match Q::fields(<Q::Head as request::Projection<Q>>::retain(head), id) {
        Ok(fields) => fields,
        Err(error) => {
            let code = Q::reject(error).status();
            let released = if FINISHED {
                let loan = root.reborrow();
                let previous = base.cast::<incoming::raw::Buffered<
                    Tag,
                    ParsedHead<Q>,
                    flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible, admit::Buffered>,
                    mem::MaybeUninit<response::Head<'d>>,
                >>();
                let body = unsafe {
                    loan.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                        (*previous.as_ptr()).body
                    )))
                    .into_slot()
                };
                body.release().try_abandon(ledger, &mut mode.body(call))
            } else {
                let loan = root.reborrow();
                let body = unsafe {
                    loan.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                        (*previous.as_ptr()).body
                    )))
                    .into_slot()
                };
                body.release().try_abandon(ledger, &mut mode.body(call))
            };
            let row = unsafe {
                root.as_mut_ptr()
                    .cast::<Entry<'row, stream::Key, I, 9>>()
                    .as_ptr()
                    .read()
            }
            .into_uninit();
            return match released {
                Ok(()) => {
                    unsafe {
                        response::raw::Status::<Tag>::install::<I, Owner, _, _, _, 9, true>(
                            row,
                            code_tag,
                            code,
                            carrier,
                            limits.max_outbound_bytes,
                            mode,
                        )
                    };
                    Ok(None)
                }
                Err(error) => {
                    drop(row);
                    Err(payload::Error::Body(body::Error::Credit(error)).code())
                }
            };
        }
    };
    let seeded = {
        // SAFETY: Entry retains the full I allocation; no prefix or body loan survives.
        let mut loan = root.reborrow();
        let metadata = loan.as_mut_ptr().cast::<Entry<'row, stream::Key, I, 9>>();
        let storage = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<mem::MaybeUninit<I>>();
        let mut input = unsafe { loan.project(storage) }.into_vacant();
        if FINISHED {
            unsafe {
                flow::raw::Receiver::<'d, C, Infallible, Infallible, admit::Finished>::seed_at(
                    &mut input,
                    offset_of!(incoming::raw::Buffered<
                        Tag, ParsedHead<Q>,
                        flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible, admit::Buffered>,
                        mem::MaybeUninit<response::Head<'d>>,
                    >, body),
                    offset_of!(Product<'d, Tag, Q, admit::Finished>, body),
                    id,
                )
            }
        } else {
            unsafe {
                flow::raw::Receiver::<'d, C, Infallible, Infallible, admit::Open>::seed_at(
                    &mut input,
                    offset_of!(incoming::raw::Buffered<
                        Tag, ParsedHead<Q>,
                        flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible>,
                        mem::MaybeUninit<response::Head<'d>>,
                    >, body),
                    offset_of!(Product<'d, Tag, Q, admit::Open>, body),
                    id,
                )
            }
        }
    };
    if let Err((release, error)) = seeded {
        drop(fields);
        let freed = release.try_abandon(ledger, &mut mode.body(call));
        let row = unsafe {
            root.as_mut_ptr()
                .cast::<Entry<'row, stream::Key, I, 9>>()
                .as_ptr()
                .read()
        }
        .into_uninit();
        return match error.into() {
            BranchError::First(error) => match freed {
                Ok(()) => {
                    M::diagnostic(mode, &error);
                    let code = C::reject_init(&error).status();
                    drop(error);
                    unsafe {
                        response::raw::Status::<Tag>::install::<I, Owner, _, _, _, 9, true>(
                            row,
                            code_tag,
                            code,
                            carrier,
                            limits.max_outbound_bytes,
                            mode,
                        )
                    };
                    Ok(None)
                }
                Err(reclaim) => {
                    drop(row);
                    M::diagnostic(mode, &error);
                    let _ = C::reject_init(&error).status();
                    drop(error);
                    Err(payload::Error::Body(body::Error::Credit(reclaim)).code())
                }
            },
            BranchError::Second(error) => {
                drop(row);
                M::diagnostic(mode, &error);
                let code = ErrorCode::from(C::reject_join(&error));
                drop(error);
                Err(match freed {
                    Ok(()) => code,
                    Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                })
            }
        };
    }
    let target = base.cast::<Product<'d, Tag, Q, admit::Open>>();
    unsafe {
        ptr::addr_of_mut!((*target.as_ptr()).prefix).write(id);
        ptr::addr_of_mut!((*target.as_ptr()).head).write(fields);
        ptr::addr_of_mut!((*target.as_ptr()).tag).write(recv);
    }
    let mut root = mem::ManuallyDrop::into_inner(root);
    let metadata = root.as_mut_ptr().cast::<Entry<'row, stream::Key, I, 9>>();
    Ok(Some(unsafe { root.project(metadata) }))
}

impl<'a, 'work, 'd, ID, M, P> Turn<'a, 'work, 'd, conn::Id<'d, ID>, M, P>
where
    ID: Identity + 'd,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
{
    pub unsafe fn finished<
        'row,
        'value,
        'task,
        'brand,
        'env,
        I,
        Q,
        C,
        Tag: Copy,
        O,
        Flat,
        Case,
        Future,
        S,
        K,
        F,
        const TOTAL: usize,
        const INDEX: usize,
        const QUOTA: usize,
        const LIVE: bool,
    >(
        &mut self,
        row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        mut value: credit::raw::Loan<
            slot::Occupied<'value, Product<'d, Tag, Q, admit::Finished>>,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        budget: NonZero<usize>,
        carrier: &mut Connection<'d, F>,
        registry: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        tasks: Pin<
            &'task mut Scope<
                'brand,
                schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
            >,
        >,
        quotas: &mut [u32; TOTAL],
        tag: Case,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: Incoming<'d>,
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        Flat: task::Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy
            + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
    {
        const {
            assert!(QUOTA <= 1);
        }
        let key = row.key();
        let call = identify(self.owner, key);
        let mut evidence = self.mode.body(call);
        let receiver = incoming::raw::Buffered::body(value.reborrow());
        let part = match flow::raw::Codec::step_closed(receiver, ledger, &mut evidence, budget) {
            Poll::Pending => {
                drop(evidence);
                drop(value.into_uninit());
                let mut row = unsafe { row.assume_init() };
                row.move_to_back(Index::at::<7>());
                return ControlTurn::idle();
            }
            Poll::Ready(Err(error)) => {
                drop(evidence);
                M::diagnostic(self.mode, &error);
                let code = ErrorCode::from(C::reject(&error));
                let code =
                    match unsafe { release_request(row, value, ledger, self.owner, self.mode) } {
                        Ok(()) => code,
                        Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                    };
                reset::<ID, Flat, _, _>(
                    carrier, self.owner, key, code, registry, index, tasks, quotas, self.mode,
                );
                drop(error);
                return ControlTurn::idle();
            }
            Poll::Ready(Ok(part)) => part,
        };
        let id = value.prefix;
        let request =
            incoming::raw::Buffered::request::<Q, _, _>(value, part, ledger, &mut evidence);
        drop(evidence);
        unsafe {
            admit::<ID, I, _, Flat, Case, Future, S, K, F, M, TOTAL, INDEX, QUOTA, LIVE>(
                row, request, id, carrier, self.owner, self.wake, registry, index, tasks, quotas,
                tag, maker, app, timer, self.mode,
            )
        }
    }

    pub unsafe fn open<'row, 'value, 'brand, I, Flat, Q, C, Tag: Copy, O, F, const LIVE: bool>(
        &mut self,
        row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        mut value: credit::raw::Loan<slot::Occupied<'value, Product<'d, Tag, Q, admit::Open>>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        budget: NonZero<usize>,
        carrier: &mut Connection<'d, F>,
        registry: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        tasks: Pin<
            &mut Scope<
                'brand,
                schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
            >,
        >,
        quotas: &mut Flat::Quotas,
    ) where
        I: Incoming<'d>,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        F: rules::Policy,
        Flat: task::Storage<'d>,
    {
        let call = identify(self.owner, row.key());
        let progress = {
            let mut evidence = self.mode.body(call);
            flow::raw::Codec::poll_open(
                incoming::raw::Buffered::body(value.reborrow()),
                ledger,
                &mut evidence,
                budget,
            )
        };
        unsafe {
            open_result::<ID, I, Flat, C, _, _, _, _, LIVE>(
                row, value, progress, ledger, carrier, self.owner, registry, index, tasks, quotas,
                self.mode,
            )
        };
    }

    pub unsafe fn consume<
        'row,
        'value,
        'task,
        'brand,
        'env,
        I,
        Q,
        C,
        Tag: Copy,
        O,
        Flat,
        Case,
        Future,
        S,
        K,
        F,
        const TOTAL: usize,
        const INDEX: usize,
        const QUOTA: usize,
        const LIVE: bool,
        const DATA: usize,
    >(
        &mut self,
        row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        mut value: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
        done_tag: Tag,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::raw::Ledger<'_, O>,
        budget: NonZero<usize>,
        carrier: &mut Connection<'d, F>,
        registry: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        tasks: Pin<
            &'task mut Scope<
                'brand,
                schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
            >,
        >,
        quotas: &mut [u32; TOTAL],
        tag: Case,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
        limits: &server::Config,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: Incoming<'d>,
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        Flat: task::Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy
            + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
    {
        const {
            assert!(DATA <= 1);
        }
        let key = row.key();
        let call = identify(self.owner, key);
        if DATA != 0 {
            if let Some(observer) = self.mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                self.mode.observe(life::Event::InputFinished(call));
            }
        }
        let mut evidence = self.mode.body(call);
        for data in data {
            let (source, permit) = data.into_parts();
            let result = {
                let mut borrowed = value.reborrow();
                let product = borrowed
                    .as_mut_ptr()
                    .cast::<Product<'d, Tag, Q, admit::Open>>();
                let max = unsafe { (*product.as_ptr()).body.bound() };
                let borrowed = unsafe { borrowed.project(product) };
                unsafe {
                    flow::raw::Receiver::join(
                        &mut incoming::raw::Buffered::body(borrowed),
                        ledger,
                        &mut evidence,
                        source,
                        carrier.ingress_root(),
                        limits.request(max),
                        limits.connection(),
                    )
                }
            };
            match result {
                Ok(()) => drop(permit),
                Err(flow::PushError::Body(error)) => {
                    drop(permit);
                    drop(evidence);
                    M::diagnostic(self.mode, &error);
                    let code = payload::Error::Body(error).code();
                    let product = value
                        .as_mut_ptr()
                        .cast::<Product<'d, Tag, Q, admit::Open>>();
                    let value = unsafe { value.project(product) };
                    let code =
                        match unsafe { release_request(row, value, ledger, self.owner, self.mode) }
                        {
                            Ok(()) => code,
                            Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                        };
                    reset::<ID, Flat, _, _>(
                        carrier, self.owner, key, code, registry, index, tasks, quotas, self.mode,
                    );
                    return ControlTurn::idle();
                }
                Err(flow::PushError::Codec(error)) => {
                    drop(evidence);
                    M::diagnostic(self.mode, error.error());
                    let code = ErrorCode::from(C::reject_join(error.error()));
                    drop(error);
                    drop(permit);
                    let product = value
                        .as_mut_ptr()
                        .cast::<Product<'d, Tag, Q, admit::Open>>();
                    let value = unsafe { value.project(product) };
                    let code =
                        match unsafe { release_request(row, value, ledger, self.owner, self.mode) }
                        {
                            Ok(()) => code,
                            Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                        };
                    reset::<ID, Flat, _, _>(
                        carrier, self.owner, key, code, registry, index, tasks, quotas, self.mode,
                    );
                    return ControlTurn::idle();
                }
            }
        }
        if DATA != 0 && matches!(boundary, Boundary::More) {
            let mut borrowed = value.reborrow();
            let product = borrowed
                .as_mut_ptr()
                .cast::<Product<'d, Tag, Q, admit::Open>>();
            let progress = flow::raw::Codec::poll_open(
                incoming::raw::Buffered::body(unsafe { borrowed.project(product) }),
                ledger,
                &mut evidence,
                budget,
            );
            drop(evidence);
            let product = value
                .as_mut_ptr()
                .cast::<Product<'d, Tag, Q, admit::Open>>();
            let value = unsafe { value.project(product) };
            unsafe {
                open_result::<ID, I, Flat, C, _, _, _, _, LIVE>(
                    row, value, progress, ledger, carrier, self.owner, registry, index, tasks,
                    quotas, self.mode,
                )
            };
            return ControlTurn::idle();
        }
        if let Err(error) =
            unsafe { Product::<'d, Tag, Q, admit::Open>::close(&mut value, done_tag) }
        {
            let product = value
                .as_mut_ptr()
                .cast::<Product<'d, Tag, Q, admit::Open>>();
            let value = unsafe { value.project(product) };
            drop(evidence);
            M::diagnostic(self.mode, &error);
            let code = payload::Error::Body(error).code();
            let code = match unsafe { release_request(row, value, ledger, self.owner, self.mode) } {
                Ok(()) => code,
                Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
            };
            reset::<ID, Flat, _, _>(
                carrier, self.owner, key, code, registry, index, tasks, quotas, self.mode,
            );
            return ControlTurn::idle();
        }
        let target = value
            .as_mut_ptr()
            .cast::<Product<'d, Tag, Q, admit::Finished>>();
        let value = unsafe { value.project(target) };
        drop(evidence);
        unsafe {
            self.finished::<I, Q, C, Tag, O, Flat, Case, Future, S, K, F, TOTAL, INDEX, QUOTA, LIVE>(
                row, value, ledger, budget, carrier, registry, index, tasks, quotas, tag, maker, app, timer,
            )
        }
    }

    pub unsafe fn closed<
        'row,
        'value,
        'brand,
        I,
        Flat,
        Q,
        C,
        Tag: Copy,
        O,
        F,
        const LIVE: bool,
        const DATA: usize,
    >(
        &mut self,
        row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        value: credit::raw::Loan<slot::Occupied<'value, Product<'d, Tag, Q, admit::Finished>>, O>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        registry: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        tasks: Pin<
            &mut Scope<
                'brand,
                schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
            >,
        >,
        quotas: &mut Flat::Quotas,
    ) where
        I: Incoming<'d>,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        F: rules::Policy,
        Flat: task::Storage<'d>,
    {
        const {
            assert!(DATA <= 1);
        }
        if DATA == 0 {
            drop(value.into_uninit());
            drop(unsafe { row.assume_init() });
            return;
        }
        let key = row.key();
        let call = identify(self.owner, key);
        if let Some(observer) = self.mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::BodyProgress);
        }
        if matches!(boundary, Boundary::End) {
            self.mode.observe(life::Event::InputFinished(call));
        }
        for data in data {
            data.discard();
        }
        let code = match unsafe { release_request(row, value, ledger, self.owner, self.mode) } {
            Ok(()) => numbers::ErrorCode::ProtocolError,
            Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
        };
        reset::<ID, Flat, _, _>(
            carrier, self.owner, key, code, registry, index, tasks, quotas, self.mode,
        );
    }

    pub unsafe fn start<
        'task,
        'brand,
        'env,
        I,
        Q,
        C,
        Tag: Copy,
        Flat,
        Case,
        Future,
        S,
        K,
        F,
        const TOTAL: usize,
        const INDEX: usize,
        const QUOTA: usize,
    >(
        &mut self,
        requests: &mut Runtime<stream::Key, I, crate::conn::DataBlock, 9>,
        account: &mut credit::raw::Account,
        key: stream::Key,
        head: RequestHead<Q>,
        length: Option<usize>,
        max_body: usize,
        boundary: Boundary,
        ids: &Seq<'d>,
        [open_tag, done_tag, code_tag]: [Tag; 3],
        carrier: &mut Connection<'d, F>,
        registry: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        tasks: Pin<
            &'task mut Scope<
                'brand,
                schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
            >,
        >,
        quotas: &mut [u32; TOTAL],
        tag: Case,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
        limits: &server::Config,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        I: Incoming<'d>,
        'd: 'env,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        Flat: task::Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy
            + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
    {
        account.scope(|mut ledger| {
            let selected = {
                let requests: &mut Records<stream::Key, I, 9> = requests;
                requests.try_vacant(key, ())
            };
            let mut selected = mem::ManuallyDrop::new(selected);
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let call = identify(self.owner, key);
            let start = match admit::Plan::new(
                <C::Buffer as flow::raw::Buffer<'d>>::INTAKE.retention(),
                max_body,
                admit::Length::from_option(length),
            )
            .try_start(limits.max_request_body_bytes, boundary)
            {
                Ok(start) => start,
                Err(error) => {
                    if matches!(boundary, Boundary::End) {
                        self.mode.observe(life::Event::InputFinished(call));
                    }
                    let code = payload::Error::Body(error).code();
                    drop(head);
                    drop(input);
                    return Ok(ControlFlow::Break(code));
                }
            };
            self.mode.observe(life::Event::HeadAdmitted(call));
            if matches!(boundary, Boundary::End) {
                self.mode.observe(life::Event::InputFinished(call));
            }
            let id = match ids.try_next() {
                Ok(id) => id,
                Err(_) => {
                    drop(input);
                    drop(head);
                    return Ok(ControlFlow::Break(numbers::ErrorCode::RefusedStream));
                }
            };
            let fields = match Q::fields(<Q::Head as request::Projection<Q>>::retain(head), id) {
                Ok(fields) => fields,
                Err(error) => {
                    drop(input);
                    let code = Q::reject(error).status();
                    return Ok(
                        match unsafe {
                            response::raw::Status::<Tag>::queue::<
                                _,
                                conn::Id<'d, ID>,
                                _,
                                _,
                                _,
                                9,
                                true,
                            >(
                                requests,
                                carrier,
                                key,
                                limits.max_outbound_bytes,
                                code,
                                code_tag,
                                self.mode,
                            )
                        } {
                            Ok(()) => ControlFlow::Continue(()),
                            Err(code) => ControlFlow::Break(code),
                        },
                    );
                }
            };
            let turn = match unsafe { input.as_mut_ptr().as_ptr().read() } {
                Ok((mut row, ())) => {
                    let pointer = row.as_mut_ptr().cast::<mem::MaybeUninit<I>>();
                    let vacant = unsafe { input.vacate(pointer) };
                    let turn = unsafe {
                        start_async::<
                            ID,
                            I,
                            Q,
                            C,
                            Tag,
                            _,
                            Flat,
                            Case,
                            Future,
                            S,
                            K,
                            F,
                            M,
                            P,
                            TOTAL,
                            INDEX,
                            QUOTA,
                        >(
                            row,
                            vacant,
                            fields,
                            id,
                            start,
                            [open_tag, done_tag, code_tag],
                            &mut ledger,
                            carrier,
                            registry,
                            index,
                            tasks,
                            quotas,
                            tag,
                            maker,
                            app,
                            timer,
                            self,
                            limits,
                        )
                    };
                    turn
                }
                Err(slot) => {
                    return match start {
                        admit::Start::Open(track) => {
                            let mut memory = mem::MaybeUninit::uninit();
                            let body = C::start::<
                                Infallible,
                                Infallible,
                                <C::Buffer as flow::raw::Buffer<'d>>::Credit,
                                usize,
                            >(
                                slot::raw::Vacant::new(&mut memory),
                                id,
                                Default::default(),
                                track,
                            );
                            let body = match body {
                                Ok(body) => {
                                    let mut body = mem::ManuallyDrop::new(body.into_uninit());
                                    let pointer = unsafe {
                                        NonNull::new_unchecked(body.get_mut().as_mut_ptr())
                                    };
                                    unsafe { input.project(pointer) }
                                }
                                Err(error) => {
                                    let code = C::reject_init(&error).status();
                                    drop(input.into_uninit());
                                    drop(fields);
                                    return Ok(
                                        match unsafe {
                                            response::raw::Status::<Tag>::queue::<
                                                _,
                                                conn::Id<'d, ID>,
                                                _,
                                                _,
                                                _,
                                                9,
                                                true,
                                            >(
                                                requests,
                                                carrier,
                                                key,
                                                limits.max_outbound_bytes,
                                                code,
                                                code_tag,
                                                self.mode,
                                            )
                                        } {
                                            Ok(()) => ControlFlow::Continue(()),
                                            Err(code) => ControlFlow::Break(code),
                                        },
                                    );
                                }
                            };
                            drop(fields);
                            let released = body
                                .release()
                                .try_abandon(&mut ledger, &mut self.mode.body(call));
                            Err(Error::incoming(slot, released))
                        }
                        admit::Start::Finished(track) => {
                            let mut memory = mem::MaybeUninit::uninit();
                            let body = flow::raw::Receiver::<
                                'd,
                                C,
                                Infallible,
                                Infallible,
                                admit::Finished,
                            >::buffered(
                                slot::raw::Vacant::new(&mut memory), id, track.into()
                            );
                            let body = match body {
                                Ok(body) => {
                                    let mut body = mem::ManuallyDrop::new(body.into_uninit());
                                    let pointer = unsafe {
                                        NonNull::new_unchecked(body.get_mut().as_mut_ptr())
                                    };
                                    unsafe { input.project(pointer) }
                                }
                                Err(error) => {
                                    let code = C::reject_init(&error).status();
                                    drop(input.into_uninit());
                                    drop(fields);
                                    return Ok(
                                        match unsafe {
                                            response::raw::Status::<Tag>::queue::<
                                                _,
                                                conn::Id<'d, ID>,
                                                _,
                                                _,
                                                _,
                                                9,
                                                true,
                                            >(
                                                requests,
                                                carrier,
                                                key,
                                                limits.max_outbound_bytes,
                                                code,
                                                code_tag,
                                                self.mode,
                                            )
                                        } {
                                            Ok(()) => ControlFlow::Continue(()),
                                            Err(code) => ControlFlow::Break(code),
                                        },
                                    );
                                }
                            };
                            drop(fields);
                            let released = body
                                .release()
                                .try_abandon(&mut ledger, &mut self.mode.body(call));
                            Err(Error::incoming(slot, released))
                        }
                    };
                }
            };
            requests.account(turn);
            Ok(ControlFlow::Continue(()))
        })
    }

    pub unsafe fn guarded<
        'task,
        'brand,
        'env,
        I,
        Q,
        C,
        G,
        Tag: Copy,
        Flat,
        Case,
        Future,
        S,
        K,
        F,
        const TOTAL: usize,
        const INDEX: usize,
        const QUOTA: usize,
    >(
        &mut self,
        requests: &mut Runtime<stream::Key, I, crate::conn::DataBlock, 9>,
        account: &mut credit::raw::Account,
        key: stream::Key,
        head: ParsedHead<Q>,
        method: &Method,
        length: Option<usize>,
        max_body: usize,
        boundary: Boundary,
        ids: &Seq<'d>,
        [open_tag, done_tag, code_tag]: [Tag; 3],
        [hold_tag, stop_tag]: [Tag; 2],
        carrier: &mut Connection<'d, F>,
        registry: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        tasks: Pin<
            &'task mut Scope<
                'brand,
                schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
            >,
        >,
        quotas: &mut [u32; TOTAL],
        tag: Case,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
        limits: &server::Config,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        I: Incoming<'d>,
        I: Incoming<'d, HeadTag = Tag, BodyTag = Tag, BodyState = State>,
        'd: 'env,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        Q::Head: request::Read<Q>,
        G: guard::Guard<S>,
        Flat: task::Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy
            + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
    {
        account.scope(|mut ledger| {
            let selected = {
                let requests: &mut Records<stream::Key, I, 9> = requests;
                requests.try_vacant(key, ())
            };
            let mut selected = mem::ManuallyDrop::new(selected);
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let call = identify(self.owner, key);
            let start = match admit::Plan::new(
                <C::Buffer as flow::raw::Buffer<'d>>::INTAKE.retention(),
                max_body,
                admit::Length::from_option(length),
            )
            .try_start(limits.max_request_body_bytes, boundary)
            {
                Ok(start) => start,
                Err(error) => {
                    if matches!(boundary, Boundary::End) {
                        self.mode.observe(life::Event::InputFinished(call));
                    }
                    let code = payload::Error::Body(error).code();
                    drop(head);
                    drop(input);
                    return Ok(ControlFlow::Break(code));
                }
            };
            self.mode.observe(life::Event::HeadAdmitted(call));
            if matches!(boundary, Boundary::End) {
                self.mode.observe(life::Event::InputFinished(call));
            }
            let writable = carrier.queued() < limits.max_outbound_bytes
                && carrier.streams().headers().is_ready();
            let mut row = match unsafe { input.as_mut_ptr().as_ptr().read() } {
                Ok((row, ())) => row,
                Err(error) => {
                    drop(input.into_uninit());
                    drop(head);
                    return if writable {
                        Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                    } else {
                        Err(Error::Incoming(error))
                    };
                }
            };
            let target = row.as_mut_ptr().cast::<mem::MaybeUninit<I>>();
            let vacant = unsafe { input.vacate(target) };
            if !writable {
                unsafe {
                    initialize_buffered::<
                        I,
                        Tag,
                        ParsedHead<Q>,
                        mem::MaybeUninit<response::Head<'d>>,
                        C::Buffer,
                        _,
                        9,
                    >(
                        row,
                        vacant,
                        head,
                        start,
                        [hold_tag, stop_tag],
                        Index::at::<8>(),
                    )
                };
                return Ok(ControlFlow::Continue(()));
            }
            let (row, vacant, head) = match unsafe {
                initial_guard::<
                    I,
                    Q,
                    G,
                    S,
                    _,
                    F,
                    event::Retirement,
                    conn::Id<'d, ID>,
                    M,
                    P,
                    9,
                    true,
                >(
                    row,
                    vacant,
                    head,
                    method,
                    *app,
                    &mut ledger,
                    carrier,
                    self.owner,
                    self.mode,
                    self.report,
                )
            } {
                Ok(request) => request,
                Err(control) => return Ok(control),
            };
            let id = match ids.try_next() {
                Ok(id) => id,
                Err(_) => {
                    drop(vacant);
                    drop(row);
                    drop(head);
                    return Ok(ControlFlow::Break(numbers::ErrorCode::RefusedStream));
                }
            };
            let fields = match Q::fields(<Q::Head as request::Projection<Q>>::retain(head), id) {
                Ok(fields) => fields,
                Err(error) => {
                    drop(vacant);
                    drop(row);
                    let code = Q::reject(error).status();
                    return Ok(
                        match unsafe {
                            response::raw::Status::<Tag>::queue::<_, conn::Id<'d, ID>, _, _, _, 9, true>(
                                requests,
                                carrier,
                                key,
                                limits.max_outbound_bytes,
                                code,
                                code_tag,
                                self.mode,
                            )
                        } {
                            Ok(()) => ControlFlow::Continue(()),
                            Err(code) => ControlFlow::Break(code),
                        },
                    );
                }
            };
            let turn = unsafe {
                start_async::<
                    ID,
                    I,
                    Q,
                    C,
                    Tag,
                    _,
                    Flat,
                    Case,
                    Future,
                    S,
                    K,
                    F,
                    M,
                    P,
                    TOTAL,
                    INDEX,
                    QUOTA,
                >(
                    row,
                    vacant,
                    fields,
                    id,
                    start,
                    [open_tag, done_tag, code_tag],
                    &mut ledger,
                    carrier,
                    registry,
                    index,
                    tasks,
                    quotas,
                    tag,
                    maker,
                    app,
                    timer,
                    self,
                    limits,
                )
            };
            requests.account(turn);
            Ok(ControlFlow::Continue(()))
        })
    }

    pub unsafe fn guard_open<'row, 'value, I, Q, C, G, S, Tag: Copy, O, F>(
        &mut self,
        mut input: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, 9>>, O>,
        method: &Method,
        app: &S,
        ids: &Seq<'d>,
        recv: Tag,
        status: Tag,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        limits: &server::Config,
    ) -> ControlFlow<numbers::ErrorCode>
    where
        I: Incoming<'d>,
        I: Incoming<'d, HeadTag = Tag, BodyTag = Tag, BodyState = State>,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        Q::Head: request::Read<Q>,
        C: flow::raw::Codec<'d>,
        C::SeedError: Into<BranchError<C::InitError, C::JoinError>>,
        G: guard::Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
    {
        let metadata = input.as_mut_ptr();
        let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<incoming::raw::Buffered<
            Tag,
            ParsedHead<Q>,
            flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible>,
            mem::MaybeUninit<response::Head<'d>>,
        >>();
        let len = unsafe { &*ptr::addr_of!((*pointer.as_ptr()).body) }.len();
        match unsafe {
            seed_request::<I, Q, C, G, S, Tag, O, F, conn::Id<'d, ID>, M, P, false>(
                input,
                method,
                app,
                ids,
                recv,
                status,
                ledger,
                carrier,
                self.owner,
                limits,
                self.mode,
                self.report,
            )
        } {
            Ok(Some(input)) => {
                let mut metadata = mem::ManuallyDrop::new(input.into_uninit());
                let mut row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                if len != 0 {
                    row.move_to_back(Index::at::<7>());
                }
                ControlFlow::Continue(())
            }
            Ok(None) => ControlFlow::Continue(()),
            Err(code) => ControlFlow::Break(code),
        }
    }

    pub unsafe fn guard_end<
        'row,
        'value,
        'task,
        'brand,
        'env,
        I,
        Q,
        C,
        G,
        Tag: Copy,
        O,
        Flat,
        Case,
        Future,
        S,
        K,
        F,
        const TOTAL: usize,
        const INDEX: usize,
        const QUOTA: usize,
    >(
        &mut self,
        input: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, 9>>, O>,
        method: &Method,
        ids: &Seq<'d>,
        recv: Tag,
        status: Tag,
        ledger: &mut credit::raw::Ledger<'_, O>,
        budget: NonZero<usize>,
        carrier: &mut Connection<'d, F>,
        registry: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        tasks: Pin<
            &'task mut Scope<
                'brand,
                schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
            >,
        >,
        quotas: &mut [u32; TOTAL],
        tag: Case,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
        limits: &server::Config,
    ) -> (
        ControlFlow<numbers::ErrorCode>,
        ControlTurn<crate::conn::DataBlock>,
    )
    where
        I: Incoming<'d>,
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        C::SeedError: Into<BranchError<C::InitError, C::JoinError>>,
        Q::Head: request::Read<Q>,
        G: guard::Guard<S>,
        I: Incoming<'d, HeadTag = Tag, BodyTag = Tag, BodyState = State>,
        Flat: task::Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy
            + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
    {
        let mut input = match unsafe {
            seed_request::<I, Q, C, G, S, Tag, O, F, conn::Id<'d, ID>, M, P, true>(
                input,
                method,
                *app,
                ids,
                recv,
                status,
                ledger,
                carrier,
                self.owner,
                limits,
                self.mode,
                self.report,
            )
        } {
            Ok(Some(input)) => input,
            Ok(None) => return (ControlFlow::Continue(()), ControlTurn::idle()),
            Err(code) => return (ControlFlow::Break(code), ControlTurn::idle()),
        };
        let metadata = input.as_mut_ptr();
        let pointer =
            unsafe { (*metadata.as_ptr()).as_mut_ptr() }
                .cast::<Product<'d, Tag, Q, admit::Finished>>();
        let value = unsafe { input.project(pointer) };
        let row = unsafe { metadata.as_ptr().read() };
        let turn = unsafe {
            self.finished::<I, Q, C, Tag, O, Flat, Case, Future, S, K, F, TOTAL, INDEX, QUOTA, true>(
                row, value, ledger, budget, carrier, registry, index, tasks, quotas, tag, maker, app, timer,
            )
        };
        (ControlFlow::Continue(()), turn)
    }

    pub unsafe fn write_fixed<'row, I, F, Route, Reply, Tag: Copy, const LIVE: bool>(
        &mut self,
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        carrier: &mut Connection<'d, F>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: Incoming<'d>,
        F: rules::Policy,
        'd: 'row,
        Reply: dispatch::Response<'d, 'd, Route, Infallible, Stream = dispatch::Never>,
    {
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress)
                .apply(unsafe { row.assume_init() });
        }
        let pointer = row
            .as_mut_ptr()
            .cast::<task::Fixed<'d, Tag, Reply>>()
            .as_ptr();
        let id = unsafe { ptr::addr_of!((*pointer).id).read() };
        let complete = unsafe { ptr::addr_of!((*pointer).output).read() };
        unsafe {
            complete_fixed::<ID, I, F, M, P, Route, Reply, LIVE>(row, id, complete, carrier, self)
        }
    }

    fn pending<'plane, I, Flat, V: schedule::raw::Variant<Flat>>(
        &mut self,
        mut selected: Lease<
            schedule::raw::Record<
                'plane,
                'd,
                Flat,
                server::Target<'d, ID>,
                owned::Dequeued<'plane, 'd, server::Target<'d, ID>>,
                V,
            >,
            lease::Open,
        >,
        requeue: bool,
        index: &direct::Table<stream::Key, fixed::Id<'_, 'd, ID, external::Key<Epoch>>>,
    ) -> (Flow, ControlTurn<crate::conn::DataBlock>)
    where
        I: Incoming<'d>,
    {
        let queue = selected.parts_mut().0.owners();
        let mut entry = if requeue {
            selected.into_parts().0.enqueue()
        } else {
            selected.into_parts().0.idle()
        };
        let target = *entry.target();
        drop(entry);
        if M::ENABLED && index.get(target.stream()).is_some() {
            self.mode.observe(life::Event::TaskPollPending(identify(
                self.owner,
                target.stream(),
            )));
        }
        (queued_flow(queue, self.owner, requeue), ControlTurn::idle())
    }

    pub unsafe fn poll_fixed<
        'plane,
        'call,
        'turn,
        I,
        F,
        Flat,
        Route,
        V,
        Case: Copy,
        Tag: Copy,
        const N: usize,
    >(
        &mut self,
        mut selected: Lease<
            schedule::raw::Record<
                'plane,
                'd,
                Flat,
                server::Target<'d, ID>,
                owned::Dequeued<'plane, 'd, server::Target<'d, ID>>,
                Case,
            >,
            lease::Open,
        >,
        mut context: Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        quota: [&mut u32; N],
        fixed: Tag,
        sent: &mut bool,
        requests: &mut Runtime<stream::Key, I, crate::conn::DataBlock, 9>,
        account: &mut credit::raw::Account,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'_, 'd, ID, external::Key<Epoch>>>,
        carrier: &mut Connection<'d, F>,
        limits: &server::Config,
    ) -> (Flow, ControlTurn<crate::conn::DataBlock>)
    where
        I: Incoming<'d>,
        F: rules::Policy,
        'd: 'call,
        'turn: 'call,
        Case: schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, V, Id<'d>>>,
        V: Fiber<'d>,
        V::Output: dispatch::Response<'d, 'd, Route, Infallible, Stream = dispatch::Never>,
    {
        const {
            assert!(N <= 1);
            assert!(mem::size_of::<I>() >= mem::size_of::<task::Fixed<'d, Tag, V::Output>>());
            assert!(mem::align_of::<I>() >= mem::align_of::<task::Fixed<'d, Tag, V::Output>>());
        }
        let (request, output) = {
            let mut value = selected.parts_mut().0.value();
            let request = value.as_ref().get_ref().id;
            // SAFETY: this typed product owns the same pinned Future field.
            let future = unsafe { value.as_mut().map_unchecked_mut(|value| &mut value.future) };
            let (output, _) = unsafe { context::raw::poll(future, context.admitted(permit)) };
            (request, output)
        };
        let requeue = context.take_requeue();
        drop(context);
        let output = match output {
            Poll::Pending => return self.pending::<I, _, _>(selected, requeue, index),
            Poll::Ready(output) => output,
        };
        let queue = selected.parts_mut().0.owners();
        let stream = selected.parts_mut().0.target().stream();
        let binding = table.entry(index, stream);
        let target = selected.into_parts().0.discard();
        for left in quota {
            *left += 1;
        }
        *sent = true;
        let Some(binding) = binding else {
            drop(output);
            return (queued_flow(queue, self.owner, false), ControlTurn::idle());
        };
        binding.discard();

        let call = identify(self.owner, target.stream());
        self.mode.observe(life::Event::TaskPollReady(call));
        let blocked = (carrier.queued() >= limits.max_outbound_bytes)
            .then_some(crate::conn::DataBlock::Egress);
        let mut vacant = match {
            let requests: &mut Records<stream::Key, I, 9> = requests;
            requests.try_vacant(stream, ())
        } {
            Ok((vacant, ())) => vacant,
            Err(failure) => {
                drop(output);
                retire(
                    requests,
                    account,
                    carrier,
                    self.owner,
                    stream,
                    self.mode,
                    rejected(failure),
                );
                call.retire(self.mode, life::Outcome::Rejected);
                return (Flow::Yield, ControlTurn::idle());
            }
        };
        if blocked.is_none() && carrier.streams().headers().is_ready() {
            if let Some(observer) = self.mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::ResponseReady);
            }
            let turn = unsafe {
                complete_fixed::<ID, I, F, M, P, Route, V::Output, false>(
                    vacant, request, output, carrier, self,
                )
            };
            return (queued_flow(queue, self.owner, false), turn);
        }
        let pointer = vacant
            .as_mut_ptr()
            .cast::<task::Fixed<'d, Tag, V::Output>>();
        unsafe {
            pointer.as_ptr().write(task::Fixed {
                tag: fixed,
                id: request,
                output,
            })
        };
        let incoming = unsafe { vacant.assume_init() };
        let turn = match blocked {
            Some(blocked) => ControlTurn::from_step(DataTurn::Blocked(blocked), WorkClass::Control),
            None => ControlTurn::blocked(crate::conn::DataBlock::Egress),
        }
        .apply(incoming);
        if let Some(observer) = self.mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        (queued_flow(queue, self.owner, false), turn)
    }

    pub unsafe fn poll_stream<
        'plane,
        'call,
        'turn,
        I,
        F,
        Flat,
        Route,
        V,
        Case: Copy,
        End,
        HeadCase: Copy,
        NativeTag: Copy,
        const N: usize,
    >(
        &mut self,
        mut selected: Lease<
            schedule::raw::Record<
                'plane,
                'd,
                Flat,
                server::Target<'d, ID>,
                owned::Dequeued<'plane, 'd, server::Target<'d, ID>>,
                Case,
            >,
            lease::Open,
        >,
        mut context: Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        head_tag: HeadCase,
        task_tag: NativeTag,
        quota: [&mut u32; N],
        sent: &mut bool,
        requests: &mut Runtime<stream::Key, I, crate::conn::DataBlock, 9>,
        account: &mut credit::raw::Account,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'_, 'd, ID, external::Key<Epoch>>>,
        carrier: &mut Connection<'d, F>,
        limits: &server::Config,
    ) -> (Flow, ControlTurn<crate::conn::DataBlock>)
    where
        I: Incoming<'d>,
        F: rules::Policy,
        'd: 'call,
        'turn: 'call,
        Case: schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, V, Id<'d>>>,
        V: Fiber<'d>,
        V::Output: dispatch::Response<'d, 'd, Route, Infallible>,
        End: Terminal<'d, Route, V::Output, Flat>,
        HeadCase: schedule::raw::Variant<Flat, Value = task::Head<HeadCase, V::Output, Id<'d>>>,
    {
        const {
            assert!(N <= 1);
        }
        let (request, output) = {
            let mut value = selected.parts_mut().0.value();
            let request = value.as_ref().get_ref().id;
            // SAFETY: this typed product owns the same pinned Future field.
            let future = unsafe { value.as_mut().map_unchecked_mut(|value| &mut value.future) };
            let (output, _) = unsafe { context::raw::poll(future, context.admitted(permit)) };
            (request, output)
        };
        let output = match output {
            Poll::Pending => {
                let requeue = context.take_requeue();
                drop(context);
                return self.pending::<I, _, _>(selected, requeue, index);
            }
            Poll::Ready(output) => output,
        };
        let queue = selected.parts_mut().0.owners();
        let stream = selected.parts_mut().0.target().stream();
        // SAFETY: The final vacancy retains the pinned storage while Future ends before Context.
        let task_row = unsafe { selected.into_parts().0.clear() };
        let _ = context.take_requeue();
        drop(context);
        *sent = true;
        let Some(binding) = table.entry(index, stream) else {
            drop(park(task_row, head_tag, output, request));
            return (queued_flow(queue, self.owner, false), ControlTurn::idle());
        };
        let blocked = (carrier.queued() >= limits.max_outbound_bytes
            || !carrier.streams().headers().is_ready())
        .then_some(crate::conn::DataBlock::Egress);
        let mut vacant = match {
            let requests: &mut Records<stream::Key, I, 9> = requests;
            requests.try_vacant(stream, ())
        } {
            Ok((vacant, ())) => vacant,
            Err(failure) => {
                retire(
                    requests,
                    account,
                    carrier,
                    self.owner,
                    stream,
                    self.mode,
                    rejected(failure),
                );
                binding.discard();
                let _ = park(task_row, head_tag, output, request).discard();
                for left in quota {
                    *left += 1;
                }
                let call = identify(self.owner, stream);
                self.mode.observe(life::Event::TaskCancelled(call));
                call.retire(self.mode, life::Outcome::Rejected);
                return (Flow::Yield, ControlTurn::idle());
            }
        };
        if blocked.is_none() {
            let call = identify(self.owner, stream);
            self.mode.observe(life::Event::TaskPollReady(call));
            if let Some(observer) = self.mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::ResponseReady);
            }
            // SAFETY: Head and registry loan belong to this same completed task and output row.
            let turn = unsafe {
                <End as Terminal<'d, Route, V::Output, Flat>>::complete(
                    self, carrier, task_row, request, output, binding, vacant, quota,
                )
            };
            return (queued_flow(queue, self.owner, false), turn);
        }
        let mut entry = park(task_row, head_tag, output, request);
        unsafe {
            vacant
                .as_mut_ptr()
                .as_ptr()
                .cast::<NativeTag>()
                .write(task_tag);
        }
        let incoming = unsafe { vacant.assume_init() };
        let turn = ControlTurn::from_step(
            blocked.map_or(DataTurn::Progress(WorkClass::Control), DataTurn::Blocked),
            WorkClass::Control,
        )
        .apply(incoming);
        entry.target().reported();
        let call = identify(self.owner, stream);
        self.mode.observe(life::Event::TaskPollReady(call));
        if let Some(observer) = self.mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        drop(binding);
        drop(entry);
        (queued_flow(queue, self.owner, false), turn)
    }

    pub fn poll_head<'plane, 'call, 'turn, I, Flat>(
        &mut self,
        selected: Lease<
            schedule::raw::Record<
                'plane,
                'd,
                Flat,
                server::Target<'d, ID>,
                owned::Dequeued<'plane, 'd, server::Target<'d, ID>>,
            >,
            lease::Open,
        >,
        mut context: Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        index: &direct::Table<stream::Key, fixed::Id<'_, 'd, ID, external::Key<Epoch>>>,
    ) -> (Flow, ControlTurn<crate::conn::DataBlock>)
    where
        I: Incoming<'d>,
        'd: 'call,
        'turn: 'call,
    {
        let admitted = context.admitted(permit);
        drop(admitted);
        let requeue = context.take_requeue();
        drop(context);
        self.pending::<I, _, _>(selected, requeue, index)
    }

    pub unsafe fn poll_body<
        'plane,
        'call,
        'turn,
        I,
        F,
        Flat,
        S,
        Case: Copy,
        Tag: Copy,
        const N: usize,
    >(
        &mut self,
        mut selected: Lease<
            schedule::raw::Record<
                'plane,
                'd,
                Flat,
                server::Target<'d, ID>,
                owned::Dequeued<'plane, 'd, server::Target<'d, ID>>,
                Case,
            >,
            lease::Open,
        >,
        mut context: Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        quota: [&mut u32; N],
        body_tag: Tag,
        end_tag: Tag,
        sent: &mut bool,
        requests: &mut Runtime<stream::Key, I, crate::conn::DataBlock, 9>,
        account: &mut credit::raw::Account,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'_, 'd, ID, external::Key<Epoch>>>,
        carrier: &mut Connection<'d, F>,
        limits: &server::Config,
    ) -> (Flow, ControlTurn<crate::conn::DataBlock>)
    where
        I: Incoming<'d>,
        F: rules::Policy,
        'd: 'call,
        'turn: 'call,
        S: Stream<'d>,
        Case: schedule::raw::Variant<Flat, Value = task::Body<Case, S>>,
        S::Item: TryInto<Chunk<'d>>,
        <S::Item as TryInto<Chunk<'d>>>::Error: Debug,
    {
        use context::raw;
        use sark_http::owner;

        const {
            assert!(N <= 1);
        }
        let output = {
            let mut value = selected.parts_mut().0.value();
            // SAFETY: these are disjoint fields of the retained initialized Body.
            // Only stream is pinned; it stays at its original address until Drop.
            let value = unsafe { value.as_mut().get_unchecked_mut() };
            let admitted = context.admitted(permit);
            if value.held {
                drop(admitted);
                Poll::Pending
            } else {
                match unsafe { raw::poll_next(Pin::new_unchecked(&mut value.stream), admitted) } {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(Some(item)) => {
                        value.held = true;
                        Poll::Ready(Some(item.try_into()))
                    }
                    Poll::Ready(None) => Poll::Ready(None),
                }
            }
        };
        let requeue = context.take_requeue();
        drop(context);
        let item = match output {
            Poll::Pending => return self.pending::<I, _, _>(selected, requeue, index),
            Poll::Ready(item) => item,
        };
        let queue = selected.parts_mut().0.owners();
        *sent = true;
        let turn = if let Some(item) = item {
            let mut entry = selected.into_parts().0.idle();
            let target = *entry.target();
            let stream = target.stream();
            let Some(binding) = table.entry(index, stream) else {
                drop(item);
                drop(entry);
                return (queued_flow(queue, self.owner, false), ControlTurn::idle());
            };
            let chunk = match item {
                Ok(chunk) => chunk,
                Err(error) => {
                    let call = identify(self.owner, stream);
                    respond(self.mode, call, &error, self.report);
                    drop(error);
                    // SAFETY: The resumed Source returned its preceding output row before retirement.
                    response::raw::retire::<_, _, _, _, true, false>(
                        carrier,
                        self.owner,
                        stream,
                        self.mode,
                        numbers::ErrorCode::InternalError,
                    );
                    binding.discard();
                    let _ = entry.discard();
                    for left in quota {
                        *left += 1;
                    }
                    call.retire(self.mode, life::Outcome::Rejected);
                    return (Flow::Yield, ControlTurn::idle());
                }
            };
            let blocked = (carrier.queued() >= limits.max_outbound_bytes)
                .then_some(crate::conn::DataBlock::Egress);
            let mut vacant = match {
                let requests: &mut Records<stream::Key, I, 9> = requests;
                requests.try_vacant(stream, ())
            } {
                Ok((vacant, ())) => vacant,
                Err(failure) => {
                    drop(chunk);
                    retire(
                        requests,
                        account,
                        carrier,
                        self.owner,
                        stream,
                        self.mode,
                        rejected(failure),
                    );
                    binding.discard();
                    let _ = entry.discard();
                    for left in quota {
                        *left += 1;
                    }
                    identify(self.owner, stream).retire(self.mode, life::Outcome::Rejected);
                    return (Flow::Yield, ControlTurn::idle());
                }
            };
            let target = vacant.as_mut_ptr();
            let acquired = unsafe {
                response::raw::BodyLayout::<Tag>::chunk::<_, conn::Id<'d, ID>, M>(
                    target, body_tag, chunk,
                )
            };
            let incoming = unsafe { vacant.assume_init() };
            let turn = ControlTurn::from_step(
                blocked.map_or(DataTurn::Progress(WorkClass::Data), DataTurn::Blocked),
                WorkClass::Data,
            )
            .apply(incoming);
            if !acquired.is_empty() {
                owners::Projection::new(self.mode).apply(owner::Effect::new(
                    identify(self.owner, stream),
                    acquired,
                    owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
                ));
            }
            drop(binding);
            drop(entry);
            turn
        } else {
            let stream = selected.parts_mut().0.target().stream();
            let binding = table.entry(index, stream);
            let target = selected.into_parts().0.discard();
            for left in quota {
                *left += 1;
            }
            if let Some(binding) = binding {
                binding.discard();
                let blocked = (carrier.queued() >= limits.max_outbound_bytes)
                    .then_some(crate::conn::DataBlock::Egress);
                let mut vacant = match {
                    let requests: &mut Records<stream::Key, I, 9> = requests;
                    requests.try_vacant(target.stream(), ())
                } {
                    Ok((vacant, ())) => vacant,
                    Err(failure) => {
                        retire(
                            requests,
                            account,
                            carrier,
                            self.owner,
                            stream,
                            self.mode,
                            rejected(failure),
                        );
                        identify(self.owner, stream).retire(self.mode, life::Outcome::Rejected);
                        return (Flow::Yield, ControlTurn::idle());
                    }
                };
                // SAFETY: End is payload-free; the Source and registry have already retired.
                unsafe { vacant.as_mut_ptr().as_ptr().cast::<Tag>().write(end_tag) };
                let incoming = unsafe { vacant.assume_init() };
                ControlTurn::from_step(
                    blocked.map_or(DataTurn::Progress(WorkClass::Control), DataTurn::Blocked),
                    WorkClass::Control,
                )
                .apply(incoming)
            } else {
                ControlTurn::idle()
            }
        };
        (queued_flow(queue, self.owner, false), turn)
    }

    pub fn drive<'brand, R, F, Flat>(
        &mut self,
        mut tasks: Pin<
            &mut Scope<
                'brand,
                schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
            >,
        >,
        quotas: &mut Flat::Quotas,
        requests: &mut Requests<R::Incoming, 9>,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        driver: &mut Local<'d>,
        carrier: &mut Connection<'d, F>,
        limits: &server::Config,
    ) -> (Progress, bool)
    where
        R: Worker<'d, ID, Task = fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        F: rules::Policy,
        Flat: Queued<'d, ID, R>,
    {
        use result::Selection;

        let mut progress = Progress::default();
        let mut sent = false;
        loop {
            let flow = {
                let mut scope = tasks.as_mut().scope();
                let item = match scope.as_mut().select(
                    owner::Scope::Exact(owner::Owner::from(self.owner)),
                    self.work,
                ) {
                    Selection::Idle => break,
                    Selection::Yielded => {
                        progress.exhaust();
                        break;
                    }
                    Selection::Ready(item) => item,
                };
                let (selected, context, permit) = item.into_parts(driver);
                let (flow, turn) = Flat::poll(
                    selected,
                    context,
                    permit,
                    quotas,
                    &mut requests.requests,
                    &mut requests.body_credit,
                    table,
                    index,
                    limits,
                    carrier,
                    self,
                    &mut sent,
                );
                requests.requests.account(turn);
                flow
            };
            progress.record();
            if matches!(flow, Flow::Yield) {
                break;
            }
        }
        (progress, sent)
    }

    pub unsafe fn write<'brand, 'row, R, F, Flat>(
        &mut self,
        row: entry::raw::Slot<'row, stream::Key, R::Incoming, 9, true>,
        carrier: &mut Connection<'d, F>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        mut scope: Pin<
            &mut Scope<
                'brand,
                schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
            >,
        >,
        quotas: &mut Flat::Quotas,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        R: Worker<'d, ID, Task = fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        'd: 'row,
        Flat: task::Storage<'d> + Queued<'d, ID, R>,
    {
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let key = row.key();
        let Some(binding) = tasks.entry(index, key) else {
            drop(row.into_uninit());
            reject::<_, _, _, _, true>(
                carrier,
                identify(self.owner, key),
                numbers::ErrorCode::InternalError,
                self.mode,
            );
            return ControlTurn::idle();
        };
        let mut entries = scope.as_mut().scope();
        let entry: schedule::raw::Record<
            '_,
            'd,
            Flat,
            server::Target<'d, ID>,
            schedule::raw::Attached<'_, 'd, server::Target<'d, ID>>,
        > = unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((
                entries.as_mut(),
                binding.task().position(),
            ))
        }
        .into();
        unsafe { Flat::consume_head(entry, binding, row, quotas, carrier, self) }
    }
}

pub trait Terminal<'d, Route, Reply, Flat>
where
    Reply: dispatch::Response<'d, 'd, Route, Infallible>,
{
    /// # Safety
    /// All three entries name the same selected task and request; headers are idle.
    unsafe fn complete<
        'slot,
        'reg,
        'row,
        ID,
        I,
        Task,
        Queue,
        M,
        P,
        F,
        const N: usize,
        const LIVE: bool,
    >(
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        carrier: &mut Connection<'d, F>,
        vacant: schedule::raw::Vacant<'slot, 'd, Flat, server::Target<'d, ID>, Queue>,
        id: Id<'d>,
        complete: Reply,
        binding: registry::Entry<'reg, Task>,
        incoming: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        quota: [&mut u32; N],
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        'd: 'row,
        ID: Identity + 'd,
        I: Incoming<'d>,
        Queue: schedule::raw::Placement<'slot, 'd, Source = server::Target<'d, ID>>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy;
}

impl<'d, Route, Reply, Flat, Case, S> Terminal<'d, Route, Reply, Flat> for task::Body<Case, S>
where
    Reply: dispatch::Response<'d, 'd, Route, Infallible, Stream = S>,
    Case: Copy + Default + schedule::raw::Variant<Flat, Value = Self>,
{
    unsafe fn complete<
        'slot,
        'reg,
        'row,
        ID,
        I,
        Task,
        Queue,
        M,
        P,
        F,
        const N: usize,
        const LIVE: bool,
    >(
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        carrier: &mut Connection<'d, F>,
        mut vacant: schedule::raw::Vacant<'slot, 'd, Flat, server::Target<'d, ID>, Queue>,
        id: Id<'d>,
        complete: Reply,
        binding: registry::Entry<'reg, Task>,
        incoming: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        quota: [&mut u32; N],
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        'd: 'row,
        ID: Identity + 'd,
        I: Incoming<'d>,
        Queue: schedule::raw::Placement<'slot, 'd, Source = server::Target<'d, ID>>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
    {
        const {
            assert!(N <= 1);
        }
        let owner = turn.owner;
        let key = incoming.key();
        let call = identify(owner, key);
        let mut output = unsafe { Output::empty(incoming, life::Outcome::Completed) };
        let error = 'unwritten: {
            let prepared;
            {
                let encoder = unsafe {
                    response::raw::Encoder::<_, M, _, conn::Id<'d, ID>, true>::new(
                        (&mut *carrier, key),
                        output.head(),
                        Some(id),
                        (
                            schedule::raw::Vacant::borrow::<Case>(&mut vacant),
                            Case::default(),
                            true,
                        ),
                    )
                };
                match <Reply as dispatch::Response<'d, 'd, Route, Infallible>>::consume(
                    complete, encoder,
                ) {
                    Ok(parts) => prepared = parts,
                    Err(error) => break 'unwritten error,
                }
            }
            let (writer, error) = 'unprepared: {
                let ready;
                let source;
                {
                    let prepared = prepared;
                    match prepared {
                        Ok(parts) => (ready, source) = parts,
                        Err(error) => break 'unprepared error,
                    }
                }
                'no_stream: {
                    {
                        let source = source;
                        match source {
                            Some(source) => drop(source.into_uninit()),
                            None => break 'no_stream,
                        }
                    }
                    let mut source = unsafe { vacant.assume_init::<Case>() };
                    if !LIVE {
                        source.target().reported();
                    }
                    let source = source.idle();
                    let (writer, progress) = ready.commit();
                    let progress =
                        progress.map(|step| step.map_break(|_| crate::conn::DataBlock::Egress));
                    return unsafe {
                        head::<_, _, _, _, _, _, _, 9, LIVE, false, true, true>(
                            output,
                            writer,
                            progress,
                            owner,
                            ControlFlow::Continue((source, binding, quota)),
                            turn.mode,
                            turn.report,
                        )
                    };
                }
                return unsafe { finish(output, ready, vacant, binding, quota, turn) };
            };
            drop(output);
            let code = failure(vacant, binding, quota, key, &error, turn);
            if let Some(retired) = writer.reset::<event::Retirement>(code) {
                retired.release(turn.mode, owner, cause::Staging::Reset);
            }
            call.retire(turn.mode, life::Outcome::Rejected);
            return ControlTurn::idle();
        };
        drop(output);
        let code = failure(vacant, binding, quota, key, &error, turn);
        if let Some(retired) = carrier.streams().retire(key, code) {
            retired.release(turn.mode, owner, cause::Staging::Reset);
        }
        call.retire(turn.mode, life::Outcome::Rejected);
        ControlTurn::idle()
    }
}

impl<'d, Route, Reply, Flat> Terminal<'d, Route, Reply, Flat> for ()
where
    Reply: dispatch::Response<'d, 'd, Route, Infallible>,
{
    unsafe fn complete<
        'slot,
        'reg,
        'row,
        ID,
        I,
        Task,
        Queue,
        M,
        P,
        F,
        const N: usize,
        const LIVE: bool,
    >(
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        carrier: &mut Connection<'d, F>,
        vacant: schedule::raw::Vacant<'slot, 'd, Flat, server::Target<'d, ID>, Queue>,
        id: Id<'d>,
        complete: Reply,
        binding: registry::Entry<'reg, Task>,
        incoming: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        quota: [&mut u32; N],
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        'd: 'row,
        ID: Identity + 'd,
        I: Incoming<'d>,
        Queue: schedule::raw::Placement<'slot, 'd, Source = server::Target<'d, ID>>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
    {
        const {
            assert!(N <= 1);
        }
        let owner = turn.owner;
        let key = incoming.key();
        let call = identify(owner, key);
        let mut output = unsafe { Output::empty(incoming, life::Outcome::Completed) };
        let encoder = unsafe {
            response::raw::Encoder::<_, M, (), conn::Id<'d, ID>, true>::new(
                (&mut *carrier, key),
                output.head(),
                Some(id),
                (),
            )
        };
        let prepared = match <Reply as dispatch::Response<'d, 'd, Route, Infallible>>::consume(
            complete, encoder,
        ) {
            Ok(parts) => parts,
            Err(error) => {
                drop(output);
                let code = failure(vacant, binding, quota, key, &error, turn);
                if let Some(retired) = carrier.streams().retire(key, code) {
                    retired.release(turn.mode, owner, cause::Staging::Reset);
                }
                call.retire(turn.mode, life::Outcome::Rejected);
                return ControlTurn::idle();
            }
        };
        match prepared {
            Ok((ready, _)) => unsafe { finish(output, ready, vacant, binding, quota, turn) },
            Err((writer, error)) => {
                drop(output);
                let code = failure(vacant, binding, quota, key, &error, turn);
                if let Some(retired) = writer.reset::<event::Retirement>(code) {
                    retired.release(turn.mode, owner, cause::Staging::Reset);
                }
                call.retire(turn.mode, life::Outcome::Rejected);
                ControlTurn::idle()
            }
        }
    }
}

fn retire<'d, I, C: Copy, F, M, const N: usize>(
    rows: &mut Runtime<stream::Key, I, crate::conn::DataBlock, N>,
    account: &mut credit::raw::Account,
    conn: &mut Connection<'d, F>,
    owner: C,
    key: stream::Key,
    mode: &mut M,
    code: numbers::ErrorCode,
) where
    I: Incoming<'d>,
    F: rules::Policy,
    M: life::Mode<C, stream::Key>,
{
    match rows.entry(key) {
        Some(entry) => unsafe {
            response::raw::entry::<_, _, _, _, N, true, false>(
                entry.into_inner(),
                account,
                conn,
                owner,
                key,
                mode,
                code,
            )
        },
        None => {
            response::raw::retire::<_, _, _, _, true, false>(conn, owner, key, mode, code);
        }
    }
}

unsafe fn complete_fixed<'row, 'd, ID, I, F, M, P, Route, Reply, const LIVE: bool>(
    row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    id: Id<'d>,
    value: Reply,
    carrier: &mut Connection<'d, F>,
    turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
) -> ControlTurn<crate::conn::DataBlock>
where
    ID: Identity + 'd,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    I: Incoming<'d>,
    F: rules::Policy,
    Reply: dispatch::Response<'d, 'd, Route, Infallible, Stream = dispatch::Never>,
{
    use dispatch::Response;
    let key = row.key();
    let call = identify(turn.owner, key);
    let mut output = unsafe { Output::empty(row, life::Outcome::Completed) };
    let encoder = unsafe {
        response::raw::Encoder::<_, M, (), conn::Id<'d, ID>, true>::new(
            (&mut *carrier, key),
            output.head(),
            Some(id),
            (),
        )
    };
    let (prepared, _) =
        match <Reply as Response<'d, 'd, Route, Infallible>>::consume(value, encoder) {
            Ok(Ok(parts)) => parts,
            Ok(Err((writer, error))) => {
                return unsafe {
                    head::<_, _, _, _, _, _, Infallible, 9, LIVE, false, true, false>(
                        output,
                        writer,
                        Err(error),
                        turn.owner,
                        ControlFlow::Break(life::Outcome::Completed),
                        turn.mode,
                        turn.report,
                    )
                };
            }
            Err(error) => {
                drop(output);
                let code = error.code();
                respond(turn.mode, call, &error, turn.report);
                reject::<_, _, _, _, true>(carrier, call, code, turn.mode);
                return ControlTurn::idle();
            }
        };
    unsafe {
        commit::<_, _, _, _, _, _, _, 9, LIVE, false, true>(
            output,
            prepared,
            None,
            turn.owner,
            life::Outcome::Completed,
            turn.mode,
            turn.report,
        )
    }
}

fn failure<'slot, 'reg, 'd, ID, T, M, P, Flat, Queue, const N: usize>(
    vacant: schedule::raw::Vacant<'slot, 'd, Flat, server::Target<'d, ID>, Queue>,
    binding: registry::Entry<'reg, T>,
    quota: [&mut u32; N],
    key: stream::Key,
    error: &crate::conn::Error,
    turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
) -> numbers::ErrorCode
where
    ID: Identity + 'd,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    Queue: schedule::raw::Placement<'slot, 'd, Source = server::Target<'d, ID>>,
{
    let code = error.code();
    respond(turn.mode, identify(turn.owner, key), error, turn.report);
    release::<ID, T, _, _, N>(vacant, binding, quota);
    code
}

unsafe fn finish<
    'slot,
    'reg,
    'row,
    'd,
    ID,
    I,
    T,
    F,
    M,
    P,
    Flat,
    Queue,
    const N: usize,
    const LIVE: bool,
>(
    output: Output<'row, 'd, I, 9, LIVE, true, false>,
    ready: streams::Writer<
        '_,
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        event::Retirement,
        NonNull<Encoded>,
    >,
    vacant: schedule::raw::Vacant<'slot, 'd, Flat, server::Target<'d, ID>, Queue>,
    binding: registry::Entry<'reg, T>,
    quota: [&mut u32; N],
    turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
) -> ControlTurn<crate::conn::DataBlock>
where
    ID: Identity + 'd,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    I: Incoming<'d>,
    F: rules::Policy,
    Queue: schedule::raw::Placement<'slot, 'd, Source = server::Target<'d, ID>>,
{
    let key = output.key();
    let (mut writer, progress) = ready.commit();
    let progress = match progress {
        Ok(progress) => progress.map_break(|_| crate::conn::DataBlock::Egress),
        Err(error) => {
            drop(output);
            let _ = writer.clear();
            let code = failure::<ID, T, M, P, _, _, N>(vacant, binding, quota, key, &error, turn);
            if let Some(retired) = writer.reset::<event::Retirement>(code) {
                retired.release(turn.mode, turn.owner, cause::Staging::Reset);
            }
            identify(turn.owner, key).retire(turn.mode, life::Outcome::Rejected);
            return ControlTurn::idle();
        }
    };
    release::<ID, T, _, _, N>(vacant, binding, quota);
    unsafe {
        head::<_, _, _, _, _, _, Infallible, 9, LIVE, false, true, false>(
            output,
            writer,
            Ok(progress),
            turn.owner,
            ControlFlow::Break(life::Outcome::Completed),
            turn.mode,
            turn.report,
        )
    }
}

fn park<'slot, 'd, F, T: Copy, Q, Tag, O, I>(
    mut row: schedule::raw::Vacant<'slot, 'd, F, T, Q>,
    tag: Tag,
    output: O,
    id: I,
) -> schedule::raw::Record<'slot, 'd, F, T, schedule::raw::Attached<'slot, 'd, Q::Source>, Tag>
where
    Q: schedule::raw::Placement<'slot, 'd>,
    Tag: schedule::raw::Variant<F, Value = task::Head<Tag, O, I>>,
{
    {
        let mut slot = schedule::raw::Vacant::borrow::<Tag>(&mut row);
        let pointer = slot.get_mut().as_mut_ptr();
        // SAFETY: this loan is the original vacant Head variant, and each field is written once.
        unsafe {
            ptr::addr_of_mut!((*pointer).tag).write(tag);
            ptr::addr_of_mut!((*pointer).completed).write(output);
            ptr::addr_of_mut!((*pointer).id).write(id);
        }
    }
    // SAFETY: every Head field is initialized and its exclusive field loan has ended.
    unsafe { row.assume_init::<Tag>() }.idle()
}

fn release<'slot, 'reg, 'd, ID, T, Flat, Queue, const N: usize>(
    vacant: schedule::raw::Vacant<'slot, 'd, Flat, server::Target<'d, ID>, Queue>,
    task: registry::Entry<'reg, T>,
    quota: [&mut u32; N],
) where
    ID: Identity + 'd,
    Queue: schedule::raw::Placement<'slot, 'd, Source = server::Target<'d, ID>>,
{
    task.discard();
    drop(vacant);
    for left in quota {
        *left += 1;
    }
}

fn queued_flow<'d, ID: Identity + 'd>(
    queue: Pin<&queue::Owned<'d, server::Target<'d, ID>>>,
    owner: conn::Id<'d, ID>,
    requeue: bool,
) -> Flow {
    if requeue
        || !matches!(
            queue.readiness(owner::Scope::Exact(owner::Owner::from(owner))),
            queue::Wake::Idle,
        )
    {
        Flow::Batch
    } else {
        Flow::Yield
    }
}
