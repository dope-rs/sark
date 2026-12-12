use crate::{
    conn::{Error, event},
    frame::numbers,
    server::{
        ParsedHead, RequestHead,
        lane::Plan,
        payload,
        response::opening,
        task::{
            self, Connection, Value, identify,
            input::{admit, guard, start},
            response,
            works::{ADMISSION_LANE, BUILD_LANE, Router},
        },
    },
    stream,
};
use dope::{
    core::{
        driver::{
            route::Identity,
            schedule::{app::Permit, clock::timer::Timer, ready::task::owner},
        },
        executor::task::{Fiber, storage::fixed::schedule},
    },
    manifold::network::listener::conn,
};
use o3::depot::{array::Index, map::keyed::exact::phase, queue::indexed::lanes::entry};
use sark_core::{
    body::{admit::Start, flow},
    deadline::{control::Transitions, timeline::Transition},
    life::Mode as _,
    manifold::{
        self,
        schedule::{Insert, Runtime, WorkClass},
        stream::Boundary,
        task::{
            Charge, Handler, Storage,
            response::{State, StreamSlot},
        },
    },
    request,
    route::{self, guard::Guard},
};
use sark_http::request::{Id, Seq};
use std::{convert::Infallible, ops::ControlFlow};

/// Exclusive connection and request store while dispatching one admitted HEAD.
pub struct Opening<'a, 'meta, 'work, 'd, I, X: Plan<'d>, const N: usize = 9> {
    pub book: &'a mut task::raw::Requests<I, N>,
    pub native: &'a mut Connection<'d, X::Fields, X::Evidence>,
    pub turn: &'a mut task::raw::Turn<'meta, 'work, 'd, X>,
    key: stream::Key,
    boundary: Boundary,
}

impl<'a, 'meta, 'work, 'd, I, X: Plan<'d>, const N: usize> Opening<'a, 'meta, 'work, 'd, I, X, N> {
    pub(in crate::server) fn new(
        book: &'a mut task::raw::Requests<I, N>,
        native: &'a mut Connection<'d, X::Fields, X::Evidence>,
        turn: &'a mut task::raw::Turn<'meta, 'work, 'd, X>,
        key: stream::Key,
        boundary: Boundary,
    ) -> Self {
        Self {
            book,
            native,
            turn,
            key,
            boundary,
        }
    }

    pub fn key(&self) -> stream::Key {
        self.key
    }

    pub fn boundary(&self) -> Boundary {
        self.boundary
    }

    pub fn body<C: flow::raw::Buffer<'d>, const TASK: bool>(
        &mut self,
        length: Option<usize>,
        max: usize,
    ) -> Result<Start, numbers::ErrorCode> {
        use sark_core::body::admit::{self, Length};
        let plan = admit::Plan::new(C::INTAKE.retention(), max, Length::from_option(length));
        let start = plan.try_start(self.turn.limits.max_request_body_bytes, self.boundary);
        if TASK {
            self.turn
                .observe_head(self.key, self.boundary, start.is_ok());
        }
        start.map_err(|error| payload::Error::Body(error).code())
    }
}

impl<'d, I, ID: Identity + 'd, X> Opening<'_, '_, '_, 'd, I, X>
where
    X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
{
    pub fn dispatch<'p, R: task::raw::Worker<'d, ID, Incoming = I>>(
        &self,
        router: &Router<'_, R, R::Registry, R::Index>,
        permit: Permit<'p, 'd>,
    ) -> Option<Permit<'p, 'd>> {
        if matches!(self.boundary, Boundary::More) {
            return None;
        }
        use crate::server::task::works::raw::Schedule;

        let rows = &self.book.requests;
        let queued = !rows.is_empty()
            && (rows.has_runnable()
                || !rows.is_vacant(Index::at::<BUILD_LANE>())
                || (R::Work::GUARDED && !rows.is_vacant(Index::at::<ADMISSION_LANE>())));
        let scope = owner::Scope::Exact(owner::Owner::from(self.turn.owner));
        (!queued && (R::task_count(router.index) == 0 || !router.core.as_ref().has_work(scope)))
            .then_some(permit)
    }

    /// # Safety
    /// The selected tags and task slot must match the generated request and future layouts.
    pub unsafe fn start<
        'task,
        'brand,
        'env,
        Q,
        Flat,
        Case,
        Future,
        S,
        K,
        const TOTAL: usize,
        const QUOTA: usize,
    >(
        &mut self,
        head: RequestHead<Q>,
        start: Start,
        ids: &Seq<'d>,
        tags: [I::Tag; 2],
        storage: task::raw::Streams<'task, 'brand, 'd, Flat, ID, Case, &'task mut [u32; TOTAL]>,
        handler: Handler<'_, 'env, 'd, K, S>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        I: task::raw::Incoming<'d>,
        'd: 'env,
        Q: route::Own<'d, Infallible, Infallible>,
        Flat: Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy
            + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>
            + Charge<[u32; TOTAL], QUOTA>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
    {
        self.book.body_credit.scope(|mut ledger| {
            let selected = self.book.requests.try_vacant(self.key);
            let Ok(id) = ids.try_next() else {
                return Ok(ControlFlow::Break(numbers::ErrorCode::RefusedStream));
            };
            let row = match selected {
                Ok(row) => row,
                Err(failure) => {
                    return admit::raw::rejected::<Q, _, _, _>(
                        failure,
                        head,
                        id,
                        start,
                        &mut ledger,
                        identify(self.turn.owner, self.key),
                        self.turn.mode,
                    )
                    .map(ControlFlow::Break);
                }
            };
            let turn = unsafe {
                start::raw::launch::<_, _, Q, _, _, _, _, _, _, _, TOTAL, QUOTA>(
                    task::raw::Input {
                        row,
                        ledger: &mut ledger,
                        native: self.native,
                        turn: self.turn,
                    },
                    head,
                    id,
                    start,
                    tags,
                    storage,
                    handler,
                )
            };
            self.book.requests.account(turn);
            Ok(ControlFlow::Continue(()))
        })
    }

    /// # Safety
    /// The guarded and admitted tags select the original buffered request layouts.
    /// A specified METHOD belongs to the same admitted stream.
    pub unsafe fn buffered<'turn, Route, G, S, A, const METHOD: u8>(
        &mut self,
        head: ParsedHead<Route::Request>,
        start: Start,
        guard: &task::raw::Guarded<'_, I::Tag>,
        permit: Option<Permit<'turn, 'd>>,
        app: &S,
        storage: A,
    ) -> Result<ControlFlow<numbers::ErrorCode>, Error>
    where
        I: task::raw::Incoming<'d>,
        Route: for<'v> manifold::Invoke<'d, S, &'v mut Value<'d, Route, S>, Infallible>,
        <Route::Request as route::Schema>::Head: request::Read<Route::Request>,
        G: Guard<S>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: response::raw::Stored<'d, conn::Id<'d, ID>>,
    {
        self.book.body_credit.scope(|mut ledger| {
            let selected = self.book.requests.try_vacant(self.key);
            if !guard::can_write(self.native, self.turn.limits.max_outbound_bytes) {
                return unsafe {
                    guard::raw::defer::<I, Route::Request, <Route::Request as route::Schema>::Body, _>(
                        &guard.waiting,
                        selected,
                        &ledger,
                        head,
                        start,
                    )
                };
            }
            let (row, head) = match unsafe {
                guard::raw::initial::<I, Route::Request, G, S, _, _>(
                    selected,
                    head,
                    guard.method,
                    app,
                    &mut ledger,
                    self.native,
                    self.turn,
                )
            } {
                Ok(request) => request,
                Err(control) => return Ok(control),
            };
            let control = unsafe {
                start::raw::buffered::<I, Route, S, _, _, A, 9, true, true, METHOD>(
                    task::raw::Input {
                        row,
                        ledger: &mut ledger,
                        native: self.native,
                        turn: self.turn,
                    },
                    head,
                    start,
                    guard.admitted,
                    permit,
                    app,
                    storage,
                )
            };
            self.book.requests.account(control);
            Ok(ControlFlow::Continue(()))
        })
    }

    /// # Safety
    /// The request, guard and task tags must select their variants in the original slots.
    pub unsafe fn guarded<
        'task,
        'brand,
        'env,
        Q,
        G,
        Flat,
        Case,
        Future,
        S,
        K,
        const TOTAL: usize,
        const QUOTA: usize,
    >(
        &mut self,
        head: ParsedHead<Q>,
        start: Start,
        ids: &Seq<'d>,
        guard: &task::raw::Guarded<'_, I::Tag>,
        storage: task::raw::Streams<'task, 'brand, 'd, Flat, ID, Case, &'task mut [u32; TOTAL]>,
        handler: Handler<'_, 'env, 'd, K, S>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        I: task::raw::Incoming<'d, BodyState = State>,
        'd: 'env,
        Q: route::Own<'d, Infallible, Infallible>,
        Q::Head: request::Read<Q>,
        G: Guard<S>,
        Flat: Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy
            + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>
            + Charge<[u32; TOTAL], QUOTA>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
    {
        self.book.body_credit.scope(|mut ledger| {
            let selected = self.book.requests.try_vacant(self.key);
            if !guard::can_write(self.native, self.turn.limits.max_outbound_bytes) {
                return unsafe {
                    guard::raw::defer::<I, Q, task::Buffer<'d, Q>, _>(
                        &guard.waiting,
                        selected,
                        &ledger,
                        head,
                        start,
                    )
                };
            }
            let (row, head) = match unsafe {
                guard::raw::initial::<I, Q, G, S, _, _>(
                    selected,
                    head,
                    guard.method,
                    *handler.state,
                    &mut ledger,
                    self.native,
                    self.turn,
                )
            } {
                Ok(request) => request,
                Err(control) => return Ok(control),
            };
            let Ok(id) = ids.try_next() else {
                return Ok(ControlFlow::Break(numbers::ErrorCode::RefusedStream));
            };
            let turn = unsafe {
                start::raw::launch::<_, _, Q, _, _, _, _, _, _, _, TOTAL, QUOTA>(
                    task::raw::Input {
                        row,
                        ledger: &mut ledger,
                        native: self.native,
                        turn: self.turn,
                    },
                    head,
                    id,
                    start,
                    guard.admitted,
                    storage,
                    handler,
                )
            };
            self.book.requests.account(turn);
            Ok(ControlFlow::Continue(()))
        })
    }
}

impl<'d, I, X> Opening<'_, '_, '_, 'd, I, X>
where
    I: task::raw::Incoming<'d>,
    X: Plan<'d, Evidence = event::Retirement>,
{
    fn reserve<'row>(
        rows: &'row mut Runtime<stream::Key, I, crate::conn::DataBlock, 9>,
        key: stream::Key,
        boundary: Boundary,
        turn: &mut task::raw::Turn<'_, '_, 'd, X>,
    ) -> Result<entry::raw::Slot<'row, stream::Key, I, 9, phase::Vacant>, Insert<stream::Key, ()>> {
        let row = rows.try_vacant(key);
        turn.observe_head(key, boundary, true);
        row
    }

    /// # Safety
    /// The selected head and tags are the two admitted Duplex layouts in I.
    pub unsafe fn duplex<H>(
        &mut self,
        head: H,
        length: Option<usize>,
        tags: [I::Tag; 2],
    ) -> Result<ControlFlow<numbers::ErrorCode>, Error> {
        let row = Self::reserve(&mut self.book.requests, self.key, self.boundary, self.turn)
            .map_err(Error::Incoming)?;
        let lane = WorkClass::Control
            .egress_lane(self.native.protocol().queued() >= self.turn.limits.max_outbound_bytes);
        unsafe {
            opening::raw::Duplex::<'d, I::Tag, H, event::Buf<'d>>::initialize(
                row,
                head,
                length,
                self.boundary,
                tags,
                lane,
            )
        };
        if let Some(observer) = self.turn.mode.observer() {
            Transitions::transition(observer, self.key, Transition::ResponseReady);
        }
        Ok(ControlFlow::Continue(()))
    }

    /// # Safety
    /// The guarded and projected tags and layouts belong to this route.
    pub unsafe fn guard_duplex<Q: route::Schema, G: Guard<S>, S>(
        &mut self,
        head: ParsedHead<Q>,
        length: Option<usize>,
        guard: &task::raw::Guarded<'_, I::Tag>,
        app: &S,
    ) -> Result<ControlFlow<numbers::ErrorCode>, Error>
    where
        Q::Head: request::Read<Q>,
    {
        let row = Self::reserve(&mut self.book.requests, self.key, self.boundary, self.turn);
        let ready = guard::can_write(self.native, self.turn.limits.max_outbound_bytes);
        if !ready {
            let row = row.map_err(Error::Incoming)?;
            unsafe {
                opening::raw::Duplex::<'d, I::Tag, ParsedHead<Q>, event::Buf<'d>>::initialize(
                    row,
                    head,
                    length,
                    self.boundary,
                    guard.waiting,
                    Index::at::<ADMISSION_LANE>(),
                )
            };
            return Ok(ControlFlow::Continue(()));
        }
        let checked = self.book.body_credit.scope(|mut ledger| unsafe {
            guard::raw::initial::<_, Q, G, _, _, _>(
                row,
                head,
                guard.method,
                app,
                &mut ledger,
                self.native,
                self.turn,
            )
        });
        let (row, head) = match checked {
            Ok(checked) => checked,
            Err(control) => return Ok(control),
        };
        unsafe {
            opening::raw::Duplex::<'d, I::Tag, RequestHead<Q>, event::Buf<'d>>::initialize(
                row,
                head,
                length,
                self.boundary,
                guard.admitted,
                WorkClass::Control.ready_lane(),
            );
        }
        if let Some(observer) = self.turn.mode.observer() {
            Transitions::transition(observer, self.key, Transition::ResponseReady);
        }
        Ok(ControlFlow::Continue(()))
    }
}
