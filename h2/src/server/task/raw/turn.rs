use crate::{
    conn::{DataBlock, Error, event},
    frame::numbers,
    server::{
        self, ParsedHead, RequestHead,
        app::Response,
        response,
        task::{
            self, Connection, identify,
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
            schedule::{app::Work, clock::timer::Timer, ready::{Target, task::owner}},
        },
        executor::task::{Fiber, storage::fixed::schedule},
    },
    manifold::network::listener::conn,
};
use o3::depot::array::Index;
use sark_core::{
    body::{credit, flow},
    life::{self, exchange},
    manifold::{
        schedule::{Records, Runtime},
        stream::Boundary,
        task::{Storage,response::State},
    },
    request,
    route::{self, guard::Guard},
};
use sark_http::{
    field::metadata::section::rules,
    method::Method,
    request::{Id, Seq},
};
use std::{convert::Infallible, mem, ops::ControlFlow, pin::Pin};

/// Borrowed resources for one application admission turn.
pub struct Turn<'meta, 'work, 'd, O, M, P> {
    pub owner: O,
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
    pub fn direct<R: task::raw::Worker<'d, ID>>(
        &self,
        app: Pin<&R>,
        book: &task::raw::Requests<R::Incoming, 9>,
        index: &R::Index,
        boundary: Boundary,
    ) -> Option<Work<'work, 'd>> {
        use crate::server::task::works::raw::Schedule;

        if matches!(boundary, Boundary::More) {
            return None;
        }
        let rows = &book.requests;
        let queued = !rows.is_empty()
            && (rows.has_runnable()
                || !rows.is_vacant(Index::at::<7>())
                || (R::Work::GUARDED && !rows.is_vacant(Index::at::<8>())));
        let scope = owner::Scope::Exact(owner::Owner::from(self.owner));
        (!queued && (R::task_count(index) == 0 || !app.has_work(scope))).then_some(self.work)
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
        requests: &mut Runtime<stream::Key, I, DataBlock, 9>,
        account: &mut credit::raw::Account,
        key: stream::Key,
        head: RequestHead<Q>,
        length: Option<usize>,
        max_body: usize,
        boundary: Boundary,
        ids: &Seq<'d>,
        [open_tag, done_tag, code_tag]: [Tag; 3],
        carrier: &mut Connection<'d, F>,
        storage: task::raw::Streams<'task, 'brand, 'd, Flat, ID, Case, &'task mut [u32; TOTAL]>,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
        limits: &server::Config,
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
        F: rules::Policy,
    {
        account.scope(|mut ledger| {
            let start = match admit::head::<C::Buffer, _, true>(
                identify(self.owner, key),
                self.mode,
                length,
                max_body,
                limits.max_request_body_bytes,
                boundary,
            ) {
                Ok(start) => start,
                Err(code) => {
                    drop(head);
                    return Ok(ControlFlow::Break(code));
                }
            };
            let selected = {
                let requests: &mut Records<stream::Key, I, 9> = requests;
                requests.try_vacant(key, ())
            };
            let mut selected = mem::ManuallyDrop::new(selected);
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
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
                        start::raw::launch::<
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
                            storage,
                            maker,
                            app,
                            timer,
                            self.mode,
                            limits,
                        )
                    };
                    turn
                }
                Err(slot) => {
                    drop(input.into_uninit());
                    return unsafe {
                        use crate::server::task::input::admit::raw::rejected;
                        rejected::<I, C, _, _, ID, _, _, _>(
                            slot,
                            fields,
                            id,
                            start,
                            requests,
                            carrier,
                            &mut ledger,
                            self.owner,
                            key,
                            code_tag,
                            limits,
                            self.mode,
                        )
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
        requests: &mut Runtime<stream::Key, I, DataBlock, 9>,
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
        storage: task::raw::Streams<'task, 'brand, 'd, Flat, ID, Case, &'task mut [u32; TOTAL]>,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
        limits: &server::Config,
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
        F: rules::Policy,
    {
        account.scope(|mut ledger| {
            let start = match admit::head::<C::Buffer, _, true>(
                identify(self.owner, key),
                self.mode,
                length,
                max_body,
                limits.max_request_body_bytes,
                boundary,
            ) {
                Ok(start) => start,
                Err(code) => {
                    drop(head);
                    return Ok(ControlFlow::Break(code));
                }
            };
            let selected = {
                let requests: &mut Records<stream::Key, I, 9> = requests;
                requests.try_vacant(key, ())
            };
            let mut selected = mem::ManuallyDrop::new(selected);
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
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
                    guard::raw::initialize_buffered::<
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
                guard::raw::initial::<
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
            let turn = unsafe {
                start::raw::launch::<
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
                    storage,
                    maker,
                    app,
                    timer,
                    self.mode,
                    limits,
                )
            };
            requests.account(turn);
            Ok(ControlFlow::Continue(()))
        })
    }
}
