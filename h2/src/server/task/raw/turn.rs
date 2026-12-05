use crate::{
    conn::{Error, event},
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
    body::flow,
    life::{self, exchange},
    manifold::{
        schedule::Records,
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
    pub fn can_dispatch<R: task::raw::Worker<'d, ID>>(
        &self,
        app: Pin<&R>,
        book: &task::raw::Requests<R::Incoming, 9>,
        index: &R::Index,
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
        !queued && (R::task_count(index) == 0 || !app.has_work(scope))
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
        book: &mut task::raw::Requests<I, 9>,
        head: RequestHead<Q>,
        length: Option<usize>,
        max_body: usize,
        boundary: Boundary,
        ids: &Seq<'d>,
        tags: [Tag; 3],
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
        let key = storage.key;
        book.body_credit.scope(|mut ledger| {
            let start = match admit::head::<C::Buffer, _, true>(
                identify(self.owner, key),
                self.mode,
                length,
                max_body,
                limits.max_request_body_bytes,
                boundary,
            ) {
                Ok(start) => start,
                Err(code) => return Ok(ControlFlow::Break(code)),
            };
            let selected = Records::try_vacant(&mut book.requests, key, ());
            let Ok(id) = ids.try_next() else {
                return Ok(ControlFlow::Break(numbers::ErrorCode::RefusedStream));
            };
            let mut row = match selected {
                Ok((row, ())) => row,
                Err(failure) => {
                    return admit::raw::rejected::<Q, C, _, _, _>(
                        failure, head, id, start, &mut ledger, self.owner, key, self.mode,
                    ).map(ControlFlow::Break);
                }
            };
            let mut target = row.as_mut_ptr().cast::<mem::MaybeUninit<I>>();
            let vacant = unsafe { ledger.bind_mut(target.as_mut()).into_vacant() };
            let turn = unsafe {
                start::raw::launch::<_, _, Q, C, _, _, _, _, _, _, _, _, _, TOTAL, INDEX, QUOTA>(
                    row, vacant, head, id, start, tags, &mut ledger, carrier, storage, maker, app,
                    timer, self.mode, limits,
                )
            };
            book.requests.account(turn);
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
        book: &mut task::raw::Requests<I, 9>,
        head: ParsedHead<Q>,
        method: &Method,
        length: Option<usize>,
        max_body: usize,
        boundary: Boundary,
        ids: &Seq<'d>,
        tags: [Tag; 3],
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
        let key = storage.key;
        book.body_credit.scope(|mut ledger| {
            let start = match admit::head::<C::Buffer, _, true>(
                identify(self.owner, key),
                self.mode,
                length,
                max_body,
                limits.max_request_body_bytes,
                boundary,
            ) {
                Ok(start) => start,
                Err(code) => return Ok(ControlFlow::Break(code)),
            };
            let selected = Records::try_vacant(&mut book.requests, key, ());
            let writable = carrier.queued() < limits.max_outbound_bytes
                && carrier.streams().headers().is_ready();
            let mut row = match selected {
                Ok((row, ())) => row,
                Err(error) => {
                    return if writable {
                        Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                    } else {
                        Err(Error::Incoming(error))
                    };
                }
            };
            let mut target = row.as_mut_ptr().cast::<mem::MaybeUninit<I>>();
            let vacant = unsafe { ledger.bind_mut(target.as_mut()).into_vacant() };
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
            let Ok(id) = ids.try_next() else {
                return Ok(ControlFlow::Break(numbers::ErrorCode::RefusedStream));
            };
            let turn = unsafe {
                start::raw::launch::<_, _, Q, C, _, _, _, _, _, _, _, _, _, TOTAL, INDEX, QUOTA>(
                    row, vacant, head, id, start, tags, &mut ledger, carrier, storage, maker, app,
                    timer, self.mode, limits,
                )
            };
            book.requests.account(turn);
            Ok(ControlFlow::Continue(()))
        })
    }
}
