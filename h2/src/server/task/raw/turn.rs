use crate::{
    conn::{Error, event},
    frame::numbers,
    server::{
        self, ParsedHead, RequestHead,
        app::Response,
        response,
        task::{
            self, identify,
            input::{admit, guard, start},
            timers::Transitions,
        },
    },
    stream,
};
use dope::{
    core::{
        driver::{
            route::Identity,
            schedule::{
                app::{Permit, Work},
                clock::timer::Timer,
                ready::{Target, task::owner},
            },
        },
        executor::task::{Fiber, storage::fixed::schedule},
    },
    manifold::network::listener::conn,
};
use o3::depot::array::Index;
use sark_core::{
    body::flow,
    life::{self, exchange},
    manifold::{
        self,
        stream::Boundary,
        task::{
            Storage,
            response::{State, StreamSlot},
        },
    },
    request,
    route::{self, guard::Guard},
};
use sark_http::{
    field::metadata::section::rules,
    method::Method,
    request::{Id, Seq},
};
use std::{convert::Infallible, mem, ops::ControlFlow};

pub struct Guarded<Tag> {
    pub method: &'static Method,
    pub waiting: [Tag; 2],
    pub admitted: [Tag; 2],
}

/// Borrowed resources for one application admission turn.
pub struct Turn<'meta, 'work, 'd, O, M, P, C = server::Config> {
    pub owner: O,
    pub limits: &'meta C,
    pub work: Work<'work, 'd>,
    pub wake: Target<'d>,
    pub mode: &'meta mut M,
    pub report: &'meta mut P,
}

impl<'a, 'work, 'd, ID, M, P> Turn<'a, 'work, 'd, conn::Id<'d, ID>, M, P>
where
    ID: Identity + 'd,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
{
    pub fn can_dispatch<R: task::raw::Worker<'d, ID>>(
        &self,
        router: &task::works::Router<'_, R, R::Registry, R::Index>,
        book: &task::raw::Requests<R::Incoming, 9>,
        boundary: Boundary,
    ) -> bool {
        use crate::server::task::works::raw::Schedule;

        if matches!(boundary, Boundary::More) {
            return false;
        }
        let rows = &book.requests;
        let queued = !rows.is_empty()
            && (rows.has_runnable()
                || !rows.is_vacant(Index::at::<7>())
                || (R::Work::GUARDED && !rows.is_vacant(Index::at::<8>())));
        let scope = owner::Scope::Exact(owner::Owner::from(self.owner));
        !queued && (R::task_count(router.index) == 0 || !router.core.as_ref().has_work(scope))
    }
}

impl<'d, I, F, E, O, M, P, const N: usize>
    task::works::events::Opening<'_, '_, '_, 'd, I, F, E, O, M, P, N>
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
    ) -> Result<sark_core::body::admit::Start, numbers::ErrorCode> {
        use sark_core::body::admit::{Length, Plan};
        let boundary = self.boundary();
        let call = identify(self.turn.owner, self.key());
        let plan = Plan::new(C::INTAKE.retention(), max, Length::from_option(length));
        let start = plan.try_start(self.turn.limits.max_request_body_bytes, boundary);
        if TASK {
            if start.is_ok() {
                self.turn.mode.observe(life::Event::HeadAdmitted(call));
            }
            if matches!(boundary, Boundary::End) {
                self.turn.mode.observe(life::Event::InputFinished(call));
            }
        }
        start.map_err(|error| server::payload::Error::Body(error).code())
    }
}

impl<'d, I, F, ID: Identity + 'd, M, P>
    task::works::events::Opening<'_, '_, '_, 'd, I, F, event::Retirement, conn::Id<'d, ID>, M, P>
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
        start: sark_core::body::admit::Start,
        ids: &Seq<'d>,
        tags: [Tag; 2],
        storage: task::raw::Streams<'task, 'brand, 'd, Flat, ID, Case, &'task mut [u32; TOTAL]>,
        handler: sark_core::manifold::task::Handler<'_, 'env, 'd, K, S>,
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
        let key = self.key();
        let book = &mut *self.book;
        let carrier = &mut *self.native;
        let turn = &mut *self.turn;
        book.body_credit.scope(|mut ledger| {
            let selected = book.requests.try_vacant(key);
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
                        identify(turn.owner, key),
                        turn.mode,
                    )
                    .map(ControlFlow::Break);
                }
            };
            let turn = unsafe {
                start::raw::launch::<_, _, Q, C, _, _, _, _, _, _, _, _, _, TOTAL, INDEX, QUOTA>(
                    task::raw::Input {
                        row,
                        ledger: &mut ledger,
                        native: carrier,
                        turn,
                    },
                    head,
                    id,
                    start,
                    tags,
                    storage,
                    handler,
                )
            };
            book.requests.account(turn);
            Ok(ControlFlow::Continue(()))
        })
    }

    /// # Safety
    /// The guarded and admitted tags select the original buffered request layouts.
    pub unsafe fn guarded_buffered<'turn, Q, C, Route, G, S, Tag: Copy, A>(
        &mut self,
        head: ParsedHead<Q>,
        start: sark_core::body::admit::Start,
        guard: &Guarded<Tag>,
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
        A::Owner: task::response::raw::Stored<'d, conn::Id<'d, ID>>,
    {
        let key = self.key();
        let book = &mut *self.book;
        let carrier = &mut *self.native;
        let turn = &mut *self.turn;
        book.body_credit.scope(|mut ledger| {
            let selected = book.requests.try_vacant(key);
            if !guard::writable(carrier, turn.limits.max_outbound_bytes) {
                return unsafe { guard.defer::<I, Q, C, _>(selected, &ledger, head, start) };
            }
            let (row, head) = match unsafe {
                guard::raw::initial::<I, Q, G, S, _, _, _, _, _, _>(
                    selected,
                    head,
                    guard.method,
                    app,
                    &mut ledger,
                    carrier,
                    turn,
                )
            } {
                Ok(request) => request,
                Err(control) => return Ok(control),
            };
            let control = unsafe {
                start::raw::buffered::<
                    I,
                    Tag,
                    mem::MaybeUninit<response::Head<'d>>,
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
                        native: carrier,
                        turn,
                    },
                    head,
                    start,
                    guard.admitted,
                    permit,
                    app,
                    storage,
                )
            };
            book.requests.account(control);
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
        start: sark_core::body::admit::Start,
        ids: &Seq<'d>,
        guard: &Guarded<Tag>,
        storage: task::raw::Streams<'task, 'brand, 'd, Flat, ID, Case, &'task mut [u32; TOTAL]>,
        handler: sark_core::manifold::task::Handler<'_, 'env, 'd, K, S>,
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
        let key = self.key();
        let book = &mut *self.book;
        let carrier = &mut *self.native;
        let turn = &mut *self.turn;
        book.body_credit.scope(|mut ledger| {
            let selected = book.requests.try_vacant(key);
            if !guard::writable(carrier, turn.limits.max_outbound_bytes) {
                return unsafe {
                    guard.defer::<I, Q, C::Buffer, _>(selected, &ledger, head, start)
                };
            }
            let (row, head) = match unsafe {
                guard::raw::initial::<I, Q, G, S, _, _, _, _, _, _>(
                    selected,
                    head,
                    guard.method,
                    *handler.state,
                    &mut ledger,
                    carrier,
                    turn,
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
                        native: carrier,
                        turn,
                    },
                    head,
                    id,
                    start,
                    guard.admitted,
                    storage,
                    handler,
                )
            };
            book.requests.account(turn);
            Ok(ControlFlow::Continue(()))
        })
    }
}
