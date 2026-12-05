use crate::{
    conn::event,
    server::{
        self, RequestHead,
        task::{self, Connection, Product, identify, input::finish, response, timers::Transitions},
    },
    stream,
};
use dope::{
    core::{
        driver::{
            route::Identity,
            schedule::{app, clock::timer::Timer},
        },
        executor::task::{Fiber, storage::fixed::schedule},
    },
    manifold::network::listener::conn,
};
use o3::{depot::array::Index, mem::slot};
use sark_core::{
    body::{self, admit, credit, flow},
    deadline::timeline::Transition,
    decode,
    life,
    manifold::{
        self,
        schedule::{ControlTurn, Vacancy},
        task::{Head, Storage, response::StreamSlot},
    },
    route,
};
use sark_http::{field::metadata::section::rules, request::Id};
use std::{convert::Infallible, mem::offset_of, ops::ControlFlow, ptr};

pub(in crate::server::task) unsafe fn buffered<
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
    const WRITABLE: bool,
>(
    row: Vacancy<'row, stream::Key, I, N>,
    mut vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    head: RequestHead<Q>,
    start: admit::Start,
    [open_tag, ready]: [Tag; 2],
    ledger: &mut credit::raw::Ledger<'_, O>,
    permit: Option<app::Permit<'turn, 'd>>,
    limits: &server::Config,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    app: &S,
    storage: A,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: task::raw::Incoming<'d>,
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
    P: task::raw::Diagnostics<Owner, M, E, TASK>,
    A: StreamSlot<Route::Stream<'d>>,
    A::Owner: response::raw::Stored<'d, Owner>,
{
    use crate::server::response;
    const {
        assert!(
            size_of::<I>()
                >= size_of::<
                    decode::raw::Buffered<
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
                    decode::raw::Buffered<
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
            offset_of!(decode::raw::Buffered<Tag,RequestHead<Q>,flow::raw::Receiver<'d,C,Infallible,Infallible,admit::Buffered>,Prefix>,body)
                == offset_of!(decode::raw::Buffered<Tag,RequestHead<Q>,flow::raw::Receiver<'d,C,Infallible,Infallible,admit::Buffered,C::Parts>,Prefix>,body)
        );
        if TASK {
            assert!(size_of::<Prefix>() == size_of::<response::Head<'d>>());
            assert!(align_of::<Prefix>() == align_of::<response::Head<'d>>());
            assert!(
                offset_of!(decode::raw::Buffered<Tag,RequestHead<Q>,flow::raw::Receiver<'d,C,Infallible,Infallible>,Prefix>,prefix)
                    == offset_of!(response::raw::HeadLayout<'d, I::HeadTag>, head)
            );
        } else {
            assert!(size_of::<Prefix>() == 0);
        }
    }
    let target = vacant.as_mut_ptr().cast::<decode::raw::Buffered<
        Tag,
        RequestHead<Q>,
        flow::raw::Receiver<'d, C, Infallible, Infallible>,
        Prefix,
    >>();
    let body = match unsafe {
        decode::raw::Buffered::<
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
    let room = WRITABLE || carrier.queued() < limits.max_outbound_bytes;
    if room
        && let Some(_permit) = permit
        && (WRITABLE || carrier.streams().headers().is_ready())
    {
        if let Some(observer) = mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        return unsafe {
            finish::raw::complete_buffered::<
                I, Q, C, Route, S, _, F, E, Owner, M, P, A, N, false, TASK,
            >(row, head, body, carrier, owner, app, storage, mode, report)
        };
    }
    drop(body.into_uninit());
    let target = target.cast::<decode::raw::Buffered<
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
    row.move_to_back(if room {
        Index::at::<0>()
    } else {
        Index::at::<4>()
    });
    if let Some(observer) = mode.observer() {
        Transitions::transition(observer, call.stream(), Transition::ResponseReady);
    }
    drop(storage);
    ControlTurn::idle()
}

pub(in crate::server::task) unsafe fn launch<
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
    const TOTAL: usize,
    const INDEX: usize,
    const QUOTA: usize,
>(
    row: Vacancy<'row, stream::Key, I, 9>,
    mut vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    head: RequestHead<Q>,
    id: Id<'d>,
    start: admit::Start,
    [open_tag, done_tag, code_tag]: [Tag; 3],
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F>,
    storage: task::raw::Streams<'task, 'brand, 'd, Flat, ID, Case, &'task mut [u32; TOTAL]>,
    maker: &K,
    app: &&'env S,
    timer: &Timer<'d>,
    mode: &mut M,
    limits: &server::Config,
) -> ControlTurn<crate::conn::DataBlock>
where
    'd: 'env,
    ID: Identity + 'd,
    I: task::raw::Incoming<'d>,
    O: credit::Origin,
    Q: route::Own<'d, Infallible, Infallible, Codec = C>,
    C: flow::raw::Codec<'d>,
    Flat: Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>,
    Future: Fiber<'d>,
    K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
    F: rules::Policy,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
{
    use crate::server::{response, task::input::admit::fields};
    let result = 'initialize: {
        let fields = match fields::<Q>(head, id) {
            Ok(fields) => fields,
            Err(code) => break 'initialize Err(code),
        };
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
                    storage.finished::<I, Q, C, Tag, O, Future, S, K, F, M, INDEX, QUOTA, false>(
                        row,
                        value,
                        ledger,
                        body::DEFAULT_BUILD_STEP_BUDGET,
                        carrier,
                        maker,
                        app,
                        timer,
                        mode,
                    )
                };
            }
            Err(error) => Err(error.status()),
        }
    };
    drop(vacant);
    match result {
        Ok(()) => drop(unsafe { row.assume_init() }),
        Err(code) => unsafe {
            response::raw::Status::<Tag>::install::<I, conn::Id<'d, ID>, _, _, _, 9, true>(
                row,
                code_tag,
                code,
                carrier,
                limits.max_outbound_bytes,
                mode,
            )
        },
    }
    ControlTurn::idle()
}

pub(in crate::server::task) fn park<'slot, 'd, F, T: Copy, Q, Tag, O, I>(
    mut row: schedule::raw::Vacant<'slot, 'd, F, T, Q>,
    tag: Tag,
    output: O,
    id: I,
) -> schedule::raw::Record<'slot, 'd, F, T, schedule::raw::Attached<'slot, 'd, Q::Source>, Tag>
where
    Q: schedule::raw::Placement<'slot, 'd>,
    Tag: schedule::raw::Variant<F, Value = Head<Tag, O, I>>,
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
