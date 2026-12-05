use crate::{
    conn::{Error, event},
    frame::numbers,
    server::{
        self, ParsedHead, RequestHead,
        task::{self, Connection, identify, response, timers::Transitions},
    },
    stream,
};
use dope::core::driver::{route::Identity, schedule::app::Permit};
use dope::manifold::network::listener::conn::Id;
use o3::{alloc,depot::{array::Index,capacity},mem::slot};
use sark_core::{
    body::{admit, credit, flow},
    decode,
    life,
    manifold::{
        self,
        schedule::{ControlTurn, Entry, Records, Runtime},
        stream::Boundary,
        task::response::StreamSlot,
    },
    request,
    route::{self, guard},
};
use sark_http::{field::metadata::section::rules, method::Method};
use std::{
    convert::Infallible,
    mem,
    ops::ControlFlow,
    pin::Pin,
    ptr::{self, NonNull},
};

/// # Safety
/// Each operation consumes only its original selected row and matching credit loan.
pub unsafe trait Select<'d, ID: Identity + 'd, const N: usize, const TASK: bool = true>:
    Sized
{
    type Incoming: task::raw::Incoming<'d>;
    type Evidence: event::Evidence;
    type Registry;
    type Index;

    fn index(cap: capacity::Count) -> Result<Self::Index, alloc::Error>;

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
        turn: &mut task::raw::Turn<'_, '_, 'd, Id<'d, ID>, M, P>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, TASK>;

    unsafe fn select<O: credit::Origin, F, M, P, const LANE: usize>(
        self: Pin<&mut Self>,
        input: credit::raw::Loan<slot::Occupied<'_, Entry<'_, stream::Key, Self::Incoming, N>>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, Self::Evidence>,
        tasks: &mut Self::Registry,
        index: &mut Self::Index,
        limits: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, Id<'d, ID>, M, P>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, TASK>;

    /// # Safety
    /// The row layouts and tags belong to this routed input and its credit account.
    unsafe fn start<'turn, Tag: Copy, Prefix, Q, C, Route, S, F, M, P, A>(
        requests: &mut Runtime<stream::Key, Self::Incoming, crate::conn::DataBlock, N>,
        account: &mut credit::raw::Account,
        key: stream::Key,
        head: RequestHead<Q>,
        length: Option<usize>,
        max_body: usize,
        boundary: Boundary,
        [open_tag, ready]: [Tag; 2],
        permit: Option<Permit<'turn, 'd>>,
        limits: &server::Config,
        carrier: &mut Connection<'d, F, Self::Evidence>,
        owner: Id<'d, ID>,
        app: &S,
        storage: A,
        mode: &mut M,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        Q: route::Schema<Body = C>,
        C: flow::raw::Buffer<'d>,
        Route: manifold::Route<S, Request = Q>,
        for<'v> Route: manifold::Invoke<
                'd,
                S,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, TASK>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: response::raw::Stored<'d, Id<'d, ID>>,
    {
        use crate::server::task::input::{admit, start::raw::buffered};
        account.scope(|mut ledger| {
            let start = match admit::head::<C, _, TASK>(
                identify(owner, key),
                mode,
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
            let selected = Records::try_vacant(requests, key, ());
            let mut row = match selected {
                Ok((row, ())) => row,
                Err(error) => {
                    drop(head);
                    return if TASK {
                        Err(Error::Incoming(error))
                    } else {
                        Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                    };
                }
            };
            let mut pointer = row.as_mut_ptr().cast::<mem::MaybeUninit<Self::Incoming>>();
            let vacant = unsafe { ledger.bind_mut(pointer.as_mut()).into_vacant() };
            let turn = unsafe {
                buffered::<_, _, Prefix, Q, _, Route, _, _, _, _, _, _, _, _, N, TASK, false>(
                    row,
                    vacant,
                    head,
                    start,
                    [open_tag, ready],
                    &mut ledger,
                    permit,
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

    /// # Safety
    /// The row layouts and tags belong to this routed input and its credit account.
    unsafe fn guarded<'turn, Tag: Copy, Prefix, Q, C, Route, G, S, F, M, P, A>(
        requests: &mut Runtime<stream::Key, Self::Incoming, crate::conn::DataBlock, N>,
        account: &mut credit::raw::Account,
        key: stream::Key,
        head: ParsedHead<Q>,
        method: &Method,
        length: Option<usize>,
        max_body: usize,
        boundary: Boundary,
        [open_tag, ready]: [Tag; 2],
        [hold_tag, stop_tag]: [Tag; 2],
        permit: Option<Permit<'turn, 'd>>,
        limits: &server::Config,
        carrier: &mut Connection<'d, F, Self::Evidence>,
        owner: Id<'d, ID>,
        app: &S,
        storage: A,
        mode: &mut M,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        Q: route::Schema<Body = C>,
        C: flow::raw::Buffer<'d>,
        Route: manifold::Route<S, Request = Q>,
        for<'v> Route: manifold::Invoke<
                'd,
                S,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, TASK>,
        G: guard::Guard<S>,
        Q::Head: request::Read<Q>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: response::raw::Stored<'d, Id<'d, ID>>,
    {
        use crate::server::task::input::{
            admit,
            guard::raw::{initial, initialize_buffered},
            reject::raw::denied_unretained,
            start::raw::buffered,
        };
        account.scope(|mut ledger| {
            let start = match admit::head::<C, _, TASK>(
                identify(owner, key),
                mode,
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
            let selected = Records::try_vacant(requests, key, ());
            let writable = carrier.queued() < limits.max_outbound_bytes
                && carrier.streams().headers().is_ready();
            let mut row = match selected {
                Ok((row, ())) => row,
                Err(error) => {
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
                                denied_unretained::<_, _, _, _, _, _, _, TASK>(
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
            let mut target = row.as_mut_ptr().cast::<mem::MaybeUninit<Self::Incoming>>();
            let vacant = unsafe { ledger.bind_mut(target.as_mut()).into_vacant() };
            if !writable {
                unsafe {
                    initialize_buffered::<Self::Incoming, Tag, ParsedHead<Q>, Prefix, C, _, N>(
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
                initial::<_, Q, G, _, _, _, _, _, _, _, N, TASK>(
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
                buffered::<_, _, Prefix, Q, _, Route, _, _, _, _, _, _, _, _, N, TASK, true>(
                    row,
                    vacant,
                    head,
                    start,
                    [open_tag, ready],
                    &mut ledger,
                    permit,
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

    /// # Safety
    /// The selected input owns the admitted response destination and typed request fields.
    unsafe fn respond<Tag: Copy, Prefix, Q, C, Route, S, O, F, M, P, A>(
        input: credit::raw::Loan<slot::Occupied<'_, Entry<'_, stream::Key, Self::Incoming, N>>, O>,
        carrier: &mut Connection<'d, F, Self::Evidence>,
        owner: Id<'d, ID>,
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
        for<'v> Route: manifold::Invoke<
                'd,
                S,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, TASK>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: response::raw::Stored<'d, Id<'d, ID>>,
    {
        use crate::server::task::input::finish::raw::complete_buffered;
        let mut backing = mem::ManuallyDrop::new(input.into_uninit());
        let mut row = unsafe { backing.as_mut_ptr().as_mut().assume_init_read() };
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let pointer = row.as_mut_ptr().cast::<decode::raw::Buffered<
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
        unsafe {
            complete_buffered::<_, Q, _, Route, _, _, _, _, _, _, _, _, N, true, TASK>(
                row, head, body, carrier, owner, app, storage, mode, report,
            )
        }
    }
}
