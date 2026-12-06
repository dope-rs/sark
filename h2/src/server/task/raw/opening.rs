use crate::{
    conn::{Error, event},
    frame::numbers,
    server::{
        ParsedHead, RequestHead,
        app::Response,
        payload,
        response::{Head, opening},
        task::{
            self, Connection, identify,
            input::{admit, guard, start},
            response,
            timers::Transitions,
        },
    },
    stream,
};
use dope::{
    core::{
        driver::{
            route::Identity,
            schedule::{app::Permit, clock::timer::Timer},
        },
        executor::task::{Fiber, storage::fixed::schedule},
    },
    manifold::network::listener::conn,
};
use o3::depot::{array::Index, queue::indexed::lanes::entry};
use sark_core::{
    body::{admit::Start, flow},
    deadline::timeline::Transition,
    life::{self, exchange},
    manifold::{
        self,
        schedule::{Insert, Runtime},
        stream::Boundary,
        task::{
            Handler, Storage,
            response::{State, StreamSlot},
        },
    },
    request,
    route::{self, guard::Guard},
};
use sark_http::{
    field::metadata::section::rules,
    request::{Id, Seq},
};
use std::{convert::Infallible, mem, ops::ControlFlow};

/// Exclusive connection and request store while dispatching one admitted HEAD.
pub struct Opening<
    'a,
    'meta,
    'work,
    'd,
    I,
    F: rules::Policy,
    E: event::Evidence,
    O,
    M,
    P,
    const N: usize = 9,
> {
    pub book: &'a mut task::raw::Requests<I, N>,
    pub native: &'a mut Connection<'d, F, E>,
    pub turn: &'a mut task::raw::Turn<'meta, 'work, 'd, O, M, P>,
    key: stream::Key,
    boundary: Boundary,
}

impl<'a, 'meta, 'work, 'd, I, F: rules::Policy, E: event::Evidence, O, M, P, const N: usize>
    Opening<'a, 'meta, 'work, 'd, I, F, E, O, M, P, N>
{
    pub(in crate::server) fn new(
        book: &'a mut task::raw::Requests<I, N>,
        native: &'a mut Connection<'d, F, E>,
        turn: &'a mut task::raw::Turn<'meta, 'work, 'd, O, M, P>,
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
}

impl<'d, I, F, E, O, M, P, const N: usize> Opening<'_, '_, '_, 'd, I, F, E, O, M, P, N>
where
    F: rules::Policy,
    E: event::Evidence,
    O: Copy,
    M: life::Mode<O, stream::Key>,
{
    pub fn body<C: flow::raw::Buffer<'d>, const TASK: bool>(
        &mut self,
        length: Option<usize>,
        max: usize,
    ) -> Result<Start, numbers::ErrorCode> {
        use sark_core::body::admit::{Length, Plan};
        let plan = Plan::new(C::INTAKE.retention(), max, Length::from_option(length));
        let start = plan.try_start(self.turn.limits.max_request_body_bytes, self.boundary);
        if TASK {
            self.turn
                .observe_head(self.key, self.boundary, start.is_ok());
        }
        start.map_err(|error| payload::Error::Body(error).code())
    }
}

impl<'d, I, F, ID: Identity + 'd, M, P>
    Opening<'_, '_, '_, 'd, I, F, event::Retirement, conn::Id<'d, ID>, M, P>
where
    F: rules::Policy,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
{
    /// # Safety
    /// The selected tags and task slot must match the generated request and future layouts.
    pub unsafe fn start<
        'task,
        'brand,
        'env,
        Q,
        C,
        Tag: Copy,
        Flat,
        Case,
        Future,
        S,
        K,
        const TOTAL: usize,
        const INDEX: usize,
        const QUOTA: usize,
    >(
        &mut self,
        head: RequestHead<Q>,
        start: Start,
        ids: &Seq<'d>,
        tags: [Tag; 2],
        storage: task::raw::Streams<'task, 'brand, 'd, Flat, ID, Case, &'task mut [u32; TOTAL]>,
        handler: Handler<'_, 'env, 'd, K, S>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        I: task::raw::Incoming<'d>,
        'd: 'env,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        Flat: Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy
            + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>,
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
                    return admit::raw::rejected::<Q, C, _, _, _>(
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
                start::raw::launch::<_, _, Q, C, _, _, _, _, _, _, _, _, _, TOTAL, INDEX, QUOTA>(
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
    pub unsafe fn buffered<'turn, Q, C, Route, G, S, Tag: Copy, A>(
        &mut self,
        head: ParsedHead<Q>,
        start: Start,
        guard: &task::raw::Guarded<'_, Tag>,
        permit: Option<Permit<'turn, 'd>>,
        app: &S,
        storage: A,
    ) -> Result<ControlFlow<numbers::ErrorCode>, Error>
    where
        I: task::raw::Incoming<'d>,
        Q: route::Schema<Body = C>,
        Q::Head: request::Read<Q>,
        C: flow::raw::Buffer<'d>,
        Route: manifold::Route<S, Request = Q>,
        for<'v> Route: manifold::Invoke<
                'd,
                S,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        G: Guard<S>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: response::raw::Stored<'d, conn::Id<'d, ID>>,
    {
        self.book.body_credit.scope(|mut ledger| {
            let selected = self.book.requests.try_vacant(self.key);
            if !guard::can_write(self.native, self.turn.limits.max_outbound_bytes) {
                return unsafe {
                    guard::raw::defer::<I, Q, C, _, _>(
                        &guard.waiting,
                        selected,
                        &ledger,
                        head,
                        start,
                    )
                };
            }
            let (row, head) = match unsafe {
                guard::raw::initial::<I, Q, G, S, _, _, _, _, _, _>(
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
                start::raw::buffered::<
                    I,
                    Tag,
                    mem::MaybeUninit<Head<'d>>,
                    Q,
                    C,
                    Route,
                    S,
                    _,
                    _,
                    _,
                    _,
                    _,
                    _,
                    A,
                    9,
                    true,
                    true,
                >(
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
        C,
        G,
        Tag: Copy,
        Flat,
        Case,
        Future,
        S,
        K,
        const TOTAL: usize,
        const INDEX: usize,
        const QUOTA: usize,
    >(
        &mut self,
        head: ParsedHead<Q>,
        start: Start,
        ids: &Seq<'d>,
        guard: &task::raw::Guarded<'_, Tag>,
        storage: task::raw::Streams<'task, 'brand, 'd, Flat, ID, Case, &'task mut [u32; TOTAL]>,
        handler: Handler<'_, 'env, 'd, K, S>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        I: task::raw::Incoming<'d, HeadTag = Tag, BodyTag = Tag, BodyState = State>,
        'd: 'env,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        Q::Head: request::Read<Q>,
        G: Guard<S>,
        Flat: Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy
            + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
    {
        self.book.body_credit.scope(|mut ledger| {
            let selected = self.book.requests.try_vacant(self.key);
            if !guard::can_write(self.native, self.turn.limits.max_outbound_bytes) {
                return unsafe {
                    guard::raw::defer::<I, Q, C::Buffer, _, _>(
                        &guard.waiting,
                        selected,
                        &ledger,
                        head,
                        start,
                    )
                };
            }
            let (row, head) = match unsafe {
                guard::raw::initial::<I, Q, G, S, _, _, _, _, _, _>(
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
                start::raw::launch::<_, _, Q, C, _, _, _, _, _, _, _, _, _, TOTAL, INDEX, QUOTA>(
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

impl<'d, I, F, Owner: Copy, M, P> Opening<'_, '_, '_, 'd, I, F, event::Retirement, Owner, M, P, 9>
where
    I: task::raw::Incoming<'d>,
    F: rules::Policy,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<Owner, stream::Key>>,
{
    fn reserve<'row>(
        rows: &'row mut Runtime<stream::Key, I, crate::conn::DataBlock, 9>,
        key: stream::Key,
        boundary: Boundary,
        turn: &mut task::raw::Turn<'_, '_, 'd, Owner, M, P>,
    ) -> Result<entry::raw::Slot<'row, stream::Key, I, 9, false>, Insert<stream::Key, ()>> {
        let row = rows.try_vacant(key);
        turn.observe_head(key, boundary, true);
        row
    }

    /// # Safety
    /// The selected head and tags are the two admitted Duplex layouts in I.
    pub unsafe fn duplex<Tag: Copy, H>(
        &mut self,
        head: H,
        length: Option<usize>,
        tags: [Tag; 2],
    ) -> Result<ControlFlow<numbers::ErrorCode>, Error> {
        let row = Self::reserve(&mut self.book.requests, self.key, self.boundary, self.turn)
            .map_err(Error::Incoming)?;
        let lane = if self.native.protocol().queued() >= self.turn.limits.max_outbound_bytes {
            Index::at::<4>()
        } else {
            Index::at::<0>()
        };
        unsafe {
            opening::raw::Duplex::<'d, Tag, H, event::raw::Buf<'d>>::initialize(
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
    pub unsafe fn guard_duplex<Q: route::Schema, G: Guard<S>, S, Tag: Copy>(
        &mut self,
        head: ParsedHead<Q>,
        length: Option<usize>,
        guard: &task::raw::Guarded<'_, Tag>,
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
                opening::raw::Duplex::<'d, Tag, ParsedHead<Q>, event::raw::Buf<'d>>::initialize(
                    row,
                    head,
                    length,
                    self.boundary,
                    guard.waiting,
                    Index::at::<8>(),
                )
            };
            return Ok(ControlFlow::Continue(()));
        }
        let checked = self.book.body_credit.scope(|mut ledger| unsafe {
            guard::raw::initial::<_, Q, G, _, _, _, _, _, _, _>(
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
            opening::raw::Duplex::<'d, Tag, RequestHead<Q>, event::raw::Buf<'d>>::initialize(
                row,
                head,
                length,
                self.boundary,
                guard.admitted,
                Index::at::<0>(),
            );
        }
        if let Some(observer) = self.turn.mode.observer() {
            Transitions::transition(observer, self.key, Transition::ResponseReady);
        }
        Ok(ControlFlow::Continue(()))
    }
}
