use crate::{
    conn::{Error, event},
    frame::numbers,
    server::{
        ParsedHead, RequestHead, Vacant,
        lane::Plan,
        payload,
        response::opening::Duplex,
        task::{
            self, Admitted, Connection, Product, Request, Tasks, Value, WORK_LANES, Waiting,
            input::{admit, guard, start},
            response,
            works::{ADMISSION_LANE, BUILD_LANE, Router},
        },
    },
};
use dope::{
    core::driver::{
        route::Identity,
        schedule::{app::Permit, clock::timer::Timer, ready::node::owner},
    },
    manifold::network::listener::conn,
};
use dope_fiber::task::{Fiber, storage::fixed::schedule::entry};
use o3::depot::{array::Index, map::keyed::exact::Refusal};
use sark_core::{
    body::{
        admit::{Buffered, Finished, Open, Start},
        credit::{self, Origin},
        flow,
    },
    deadline::{control::Transitions, timeline::Transition},
    life::Mode as _,
    manifold::{
        self,
        schedule::{Runtime, WorkClass},
        stream::Boundary,
        task::{Charge, Handler, Storage, response::StreamSlot},
    },
    request,
    route::{self, guard::Guard},
};
use sark_http::{
    method::Method,
    request::{Id, Seq},
};
use std::{convert::Infallible, ops::ControlFlow};

/// Exclusive connection and request store while dispatching one admitted HEAD.
pub struct Opening<
    'a,
    'row,
    'meta,
    'work,
    'd,
    I,
    O: Origin,
    X: Plan<'d>,
    const N: usize = WORK_LANES,
> {
    pub book: &'a mut super::Book<'row, I, O, N>,
    pub native: &'a mut Connection<'d, X::Fields, X::Evidence>,
    pub turn: &'a mut super::Turn<'meta, 'work, 'd, X>,
    key: crate::Key,
    boundary: Boundary,
}

impl<'a, 'row, 'meta, 'work, 'd, I, O: Origin, X: Plan<'d>, const N: usize>
    Opening<'a, 'row, 'meta, 'work, 'd, I, O, X, N>
{
    pub(in crate::server) fn new(
        book: &'a mut super::Book<'row, I, O, N>,
        native: &'a mut Connection<'d, X::Fields, X::Evidence>,
        turn: &'a mut super::Turn<'meta, 'work, 'd, X>,
        key: crate::Key,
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

    pub fn key(&self) -> crate::Key {
        self.key
    }

    pub fn boundary(&self) -> Boundary {
        self.boundary
    }

    pub fn body<C: flow::Buffer<'d>, const TASK: bool>(
        &mut self,
        length: Option<usize>,
        max: usize,
    ) -> Result<Start, numbers::ErrorCode> {
        use sark_core::body::admit::Plan;
        let start = Plan::try_framed::<C>(
            length,
            max,
            self.turn.limits.max_request_body_bytes,
            self.boundary,
        );
        if TASK {
            self.turn
                .observe_head(self.key, self.boundary, start.is_ok());
        }
        start.map_err(|error| payload::Error::Body(error).code())
    }
}

impl<'d, I, O: Origin, ID: Identity + 'd, X> Opening<'_, '_, '_, '_, 'd, I, O, X>
where
    X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
{
    pub fn dispatch<'p, R: super::Worker<'d, ID, Incoming<O> = I>>(
        &self,
        router: &Router<'_, R, R::Registry, R::Index>,
        permit: Permit<'p, 'd>,
    ) -> Option<Permit<'p, 'd>> {
        if matches!(self.boundary, Boundary::More) {
            return None;
        }
        use crate::server::task::works::Schedule;

        let rows = &*self.book.requests;
        let queued = !rows.is_empty()
            && (rows.has_runnable()
                || !rows.is_vacant(Index::at::<BUILD_LANE>())
                || (R::Work::GUARDED && !rows.is_vacant(Index::at::<ADMISSION_LANE>())));
        let scope = owner::Scope::Exact(owner::Owner::from(self.turn.owner));
        (!queued && (R::task_count(router.index) == 0 || !router.core.as_ref().has_work(scope)))
            .then_some(permit)
    }

    pub fn start<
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
        cases: (
            impl FnOnce(credit::Loan<Product<'d, Q, Open>, O>) -> I,
            impl FnOnce(credit::Loan<Product<'d, Q, Finished>, O>) -> I,
        ),
        storage: Tasks<'task, 'brand, 'd, Flat, ID, Case, TOTAL>,
        handler: Handler<'_, 'env, 'd, K, S>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, Error>
    where
        I: super::Incoming<'d>,
        'd: 'env,
        Q: route::Own<'d, Infallible, Infallible>,
        Flat: Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy
            + entry::Variant<Flat, Value = entry::Future<Case, Future, Id<'d>>>
            + Charge<[u32; TOTAL], QUOTA>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
    {
        let Ok(id) = ids.try_next() else {
            return Ok(ControlFlow::Break(numbers::ErrorCode::RefusedStream));
        };
        let row = match self.book.requests.try_vacant(self.key) {
            Ok(row) => row,
            Err(failure) => {
                return admit::rejected::<Q>(failure, head, id).map(ControlFlow::Break);
            }
        };
        let turn = start::launch::<_, _, Q, O, _, _, _, _, _, _, TOTAL, QUOTA>(
            row,
            (&mut self.book.body_credit, self.native, self.turn),
            head,
            id,
            start,
            cases,
            (storage, handler),
        );
        self.book.requests.account(turn);
        Ok(ControlFlow::Continue(()))
    }

    pub fn buffered<'turn, Route, G, S, A, const METHOD: u8>(
        &mut self,
        head: ParsedHead<Route::Request>,
        start: Start,
        (method, waiting, end, open, ready): (
            &Method,
            impl FnOnce(credit::Loan<Waiting<'d, Route::Request>, O>) -> I,
            impl FnOnce(credit::Loan<Waiting<'d, Route::Request, Buffered>, O>) -> I,
            impl FnOnce(credit::Loan<Request<'d, Route::Request>, O>) -> I,
            impl FnOnce(Admitted<'d, Route::Request>) -> I,
        ),
        permit: Option<Permit<'turn, 'd>>,
        app: &S,
        storage: A,
    ) -> Result<ControlFlow<numbers::ErrorCode>, Error>
    where
        I: super::Incoming<'d>,
        Route: for<'v> manifold::Invoke<'d, S, &'v mut Value<'d, Route, S>, Infallible>,
        <Route::Request as route::Schema>::Head: request::Read<Route::Request>,
        G: Guard<S>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: response::Stored<'d, conn::Id<'d, ID>>,
    {
        let (row, head, start) = match guard::select::<
            I,
            Route::Request,
            <Route::Request as route::Schema>::Body,
            G,
            S,
            O,
            _,
        >(
            self.book.requests.try_vacant(self.key),
            (self.native, self.turn),
            head,
            start,
            (method, waiting, end),
            &self.book.body_credit,
            app,
        ) {
            ControlFlow::Continue(ready) => ready,
            ControlFlow::Break(result) => return result,
        };
        let control = start::buffered::<I, Route, S, O, _, A, WORK_LANES, true, true, METHOD>(
            row,
            (&self.book.body_credit, self.native, self.turn),
            head,
            start,
            (open, ready),
            permit,
            (app, storage),
        );
        self.book.requests.account(control);
        Ok(ControlFlow::Continue(()))
    }

    pub fn guarded<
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
        (method, waiting, end, open, done): (
            &Method,
            impl FnOnce(credit::Loan<Waiting<'d, Q, Open, task::Buffer<'d, Q>>, O>) -> I,
            impl FnOnce(credit::Loan<Waiting<'d, Q, Buffered, task::Buffer<'d, Q>>, O>) -> I,
            impl FnOnce(credit::Loan<Product<'d, Q, Open>, O>) -> I,
            impl FnOnce(credit::Loan<Product<'d, Q, Finished>, O>) -> I,
        ),
        storage: Tasks<'task, 'brand, 'd, Flat, ID, Case, TOTAL>,
        handler: Handler<'_, 'env, 'd, K, S>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, Error>
    where
        I: super::Incoming<'d>,
        'd: 'env,
        Q: route::Own<'d, Infallible, Infallible>,
        Q::Head: request::Read<Q>,
        G: Guard<S>,
        Flat: Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy
            + entry::Variant<Flat, Value = entry::Future<Case, Future, Id<'d>>>
            + Charge<[u32; TOTAL], QUOTA>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
    {
        let (row, head, start) = match guard::select::<I, Q, task::Buffer<'d, Q>, G, S, O, _>(
            self.book.requests.try_vacant(self.key),
            (self.native, self.turn),
            head,
            start,
            (method, waiting, end),
            &self.book.body_credit,
            *handler.state,
        ) {
            ControlFlow::Continue(ready) => ready,
            ControlFlow::Break(result) => return result,
        };
        let Ok(id) = ids.try_next() else {
            return Ok(ControlFlow::Break(numbers::ErrorCode::RefusedStream));
        };
        let turn = start::launch::<_, _, Q, O, _, _, _, _, _, _, TOTAL, QUOTA>(
            row,
            (&mut self.book.body_credit, self.native, self.turn),
            head,
            id,
            start,
            (open, done),
            (storage, handler),
        );
        self.book.requests.account(turn);
        Ok(ControlFlow::Continue(()))
    }
}

impl<'d, I, O: Origin, X> Opening<'_, '_, '_, '_, 'd, I, O, X>
where
    I: super::Incoming<'d>,
    X: Plan<'d, Evidence = event::Retirement>,
{
    fn reserve<'row>(
        rows: &'row mut Runtime<crate::Key, I, crate::conn::DataBlock, WORK_LANES>,
        key: crate::Key,
        boundary: Boundary,
        turn: &mut super::Turn<'_, '_, 'd, X>,
    ) -> Result<Vacant<'row, I>, Refusal<crate::Key>> {
        let row = rows.try_vacant(key);
        turn.observe_head(key, boundary, true);
        row
    }

    pub fn duplex<H>(
        &mut self,
        head: H,
        length: Option<usize>,
        open: impl FnOnce(Duplex<H, event::Buf<'d>>) -> I,
    ) -> Result<ControlFlow<numbers::ErrorCode>, Error> {
        let row = Self::reserve(self.book.requests, self.key, self.boundary, self.turn)
            .map_err(Error::Incoming)?;
        let lane = WorkClass::Control
            .egress_lane(self.native.protocol().queued() >= self.turn.limits.max_outbound_bytes);
        Duplex::initialize(row, head, length, self.boundary, open, lane);
        if let Some(observer) = self.turn.mode.observer() {
            Transitions::transition(observer, self.key, Transition::ResponseReady);
        }
        Ok(ControlFlow::Continue(()))
    }

    pub fn guard_duplex<Q: route::Schema, G: Guard<S>, S>(
        &mut self,
        head: ParsedHead<Q>,
        length: Option<usize>,
        method: &Method,
        waiting: impl FnOnce(Duplex<ParsedHead<Q>, event::Buf<'d>>) -> I,
        open: impl FnOnce(Duplex<RequestHead<Q>, event::Buf<'d>>) -> I,
        app: &S,
    ) -> Result<ControlFlow<numbers::ErrorCode>, Error>
    where
        Q::Head: request::Read<Q>,
    {
        let row = Self::reserve(self.book.requests, self.key, self.boundary, self.turn);
        let ready = guard::can_write(self.native, self.turn.limits.max_outbound_bytes);
        if !ready {
            let row = row.map_err(Error::Incoming)?;
            Duplex::initialize(
                row,
                head,
                length,
                self.boundary,
                waiting,
                Index::at::<ADMISSION_LANE>(),
            );
            return Ok(ControlFlow::Continue(()));
        }
        let (row, head) =
            match guard::initial::<_, Q, G, _, _>(row, head, method, app, self.native, self.turn) {
                Ok(checked) => checked,
                Err(control) => return Ok(control),
            };
        Duplex::initialize(
            row,
            head,
            length,
            self.boundary,
            open,
            WorkClass::Control.ready_lane(),
        );
        if let Some(observer) = self.turn.mode.observer() {
            Transitions::transition(observer, self.key, Transition::ResponseReady);
        }
        Ok(ControlFlow::Continue(()))
    }
}
