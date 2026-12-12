use crate::{
    conn::event,
    server::{
        RequestHead,
        lane::Plan,
        task::{
            self, Admitted, Buffered, Product, Value, identify, input::finish, response,
        },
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
use o3::depot::{map::keyed::exact::phase, queue::indexed::lanes::entry};
use sark_core::{
    body::{admit, credit},
    deadline::{control::Transitions, timeline::Transition},
    life::Mode as _,
    manifold::{
        self,
        schedule::{ControlTurn, WorkClass},
        task::{Charge, Handler, Head, Storage, response::StreamSlot},
    },
    route,
};
use sark_http::request::Id;
use std::{
    convert::Infallible,
    mem::{MaybeUninit, offset_of},
    ops::ControlFlow,
    ptr,
};

pub(in crate::server::task) unsafe fn buffered<
    'row,
    'turn,
    'd,
    I,
    Route,
    S,
    O,
    X,
    A,
    const N: usize,
    const TASK: bool,
    const WRITABLE: bool,
    const METHOD: u8,
>(
    task::raw::Input {
        mut row,
        ledger,
        native: carrier,
        turn,
    }: task::raw::Input<
        '_,
        '_,
        '_,
        '_,
        'd,
        entry::raw::Slot<'row, stream::Key, I, N, phase::Vacant>,
        O,
        X,
    >,
    head: RequestHead<Route::Request>,
    start: admit::Start,
    [open_tag, ready]: [I::Tag; 2],
    permit: Option<app::Permit<'turn, 'd>>,
    app: &S,
    storage: A,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: task::raw::Incoming<'d>,
    O: credit::Origin,
    Route: for<'v> manifold::Invoke<'d, S, &'v mut Value<'d, Route, S>, Infallible>,
    X: Plan<'d>,
    X::Report: task::raw::Diagnostics<X::Conn, X::Mode, X::Evidence, TASK>,
    A: StreamSlot<Route::Stream<'d>>,
    A::Owner: response::raw::Stored<'d, X::Conn>,
{
    use crate::server::response;
    type Request<'d, I, Q, Phase = admit::Open> =
        Buffered<'d, I, RequestHead<Q>, <Q as route::Schema>::Body, Phase>;
    const {
        assert!(size_of::<I>() >= size_of::<Admitted<'d, I, Route::Request>>());
        assert!(align_of::<I>() >= align_of::<Admitted<'d, I, Route::Request>>());
        assert!(
            offset_of!(Request<'d, I, Route::Request, admit::Buffered>, body)
                == offset_of!(Admitted<'d, I, Route::Request>, body)
        );
        if TASK {
            assert!(size_of::<I::BufferedPrefix>() == size_of::<response::Head<'d>>());
            assert!(align_of::<I::BufferedPrefix>() == align_of::<response::Head<'d>>());
            assert!(
                offset_of!(Request<'d, I, Route::Request>, prefix)
                    == offset_of!(response::raw::HeadLayout<'d, I::Tag>, head)
            );
        } else {
            assert!(size_of::<I::BufferedPrefix>() == 0);
        }
    }
    let mut pointer = row.as_mut_ptr().cast::<MaybeUninit<I>>();
    let target = pointer.cast::<Request<'d, I, Route::Request>>();
    // SAFETY: this loan is the original request row in this ledger's store.
    let input = unsafe { ledger.bind_mut(pointer.as_mut()) };
    let body = match unsafe { Request::<'d, I, Route::Request>::start(input, start) } {
        ControlFlow::Continue(body) => {
            body.into_uninit();
            unsafe {
                ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
                ptr::addr_of_mut!((*target.as_ptr()).tag).write(open_tag);
            }
            unsafe { row.assume_init() };
            drop(storage);
            return ControlTurn::idle();
        }
        ControlFlow::Break(body) => body,
    };
    let call = identify(turn.owner, row.key());
    let body = {
        let mut evidence = turn.mode.body(call);
        let body = body.admit(ledger, &mut evidence);
        credit::Mutation::BuildReady.record(&mut evidence);
        body
    };
    let room = WRITABLE || carrier.protocol().queued() < turn.limits.max_outbound_bytes;
    if room
        && let Some(_permit) = permit
        && (WRITABLE || carrier.protocol().is_idle())
    {
        if let Some(observer) = turn.mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        return unsafe {
            finish::raw::complete_buffered::<_, Route, _, _, _, N, phase::Vacant, TASK, METHOD>(
                row, head, body, carrier, app, storage, turn,
            )
        };
    }
    body.into_uninit();
    let target = target.cast::<Admitted<'d, I, Route::Request>>();
    unsafe {
        ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
        ptr::addr_of_mut!((*target.as_ptr()).tag).write(ready);
    }
    let mut row = unsafe { row.assume_init() };
    row.move_to_back(WorkClass::Control.egress_lane(!room));
    if let Some(observer) = turn.mode.observer() {
        Transitions::transition(observer, call.stream(), Transition::ResponseReady);
    }
    drop(storage);
    ControlTurn::idle()
}

pub(in crate::server::task) unsafe fn launch<
    'row,
    'task,
    'brand,
    'env,
    'd,
    ID,
    I,
    Q,
    O,
    Flat,
    Case,
    Future,
    S,
    K,
    X,
    const TOTAL: usize,
    const QUOTA: usize,
>(
    task::raw::Input {
        mut row,
        ledger,
        native: carrier,
        turn,
    }: task::raw::Input<
        '_,
        '_,
        '_,
        '_,
        'd,
        entry::raw::Slot<'row, stream::Key, I, 9, phase::Vacant>,
        O,
        X,
    >,
    head: RequestHead<Q>,
    id: Id<'d>,
    start: admit::Start,
    [open_tag, done_tag]: [I::Tag; 2],
    storage: task::raw::Streams<'task, 'brand, 'd, Flat, ID, Case, &'task mut [u32; TOTAL]>,
    handler: Handler<'_, 'env, 'd, K, S>,
) -> ControlTurn<crate::conn::DataBlock>
where
    'd: 'env,
    ID: Identity + 'd,
    I: task::raw::Incoming<'d>,
    O: credit::Origin,
    Q: route::Own<'d, Infallible, Infallible>,
    Flat: Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy
        + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>
        + Charge<[u32; TOTAL], QUOTA>,
    Future: Fiber<'d>,
    K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
    X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
{
    use crate::server::{response, task::input::admit::fields};
    let result = 'initialize: {
        let fields = match fields::<Q>(head, id) {
            Ok(fields) => fields,
            Err(code) => break 'initialize Err(code),
        };
        let mut pointer = row.as_mut_ptr().cast::<MaybeUninit<I>>();
        // SAFETY: this admitted vacancy and ledger remain with their original request store.
        let mut vacant = unsafe { ledger.bind_mut(pointer.as_mut()).into_vacant() };
        let result = unsafe {
            Product::<'d, I, Q, admit::Open>::initialize(
                &mut vacant,
                fields,
                id,
                start,
                [open_tag, done_tag],
            )
        };
        match result {
            Ok(ControlFlow::Continue(value)) => {
                value.into_uninit();
                Ok(())
            }
            Ok(ControlFlow::Break(value)) => {
                return unsafe {
                    storage.finished::<I, Q, O, Future, S, K, X::Fields, X::Mode, QUOTA, phase::Vacant>(
                        row, value, ledger, carrier, handler, turn.mode,
                    )
                };
            }
            Err(error) => Err(error.status()),
        }
    };
    match result {
        Ok(()) => {
            unsafe { row.assume_init() };
        }
        Err(code) => unsafe {
            response::raw::Status::<I::Tag>::install::<I, X::Conn, _, 9, true>(
                row,
                code,
                carrier.protocol().queued() >= turn.limits.max_outbound_bytes,
                turn.mode,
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
