use crate::{
    conn::event,
    server::{
        RequestHead, Vacant,
        lane::Plan,
        response::status,
        task::{
            Admitted, Product, Ready, Request, Resources, Tasks, Value, WORK_LANES, identify,
            input::{admit::fields, finish},
            response, run,
        },
    },
};
use dope::{
    core::driver::{
        route::Identity,
        schedule::{app, clock::timer::Timer},
    },
    manifold::network::listener::conn,
};
use dope_fiber::task::{Fiber, storage::fixed::schedule::entry};
use o3::mem::slot;
use sark_core::{
    body::{admit, credit},
    deadline::{control::Transitions, timeline::Transition},
    life::Mode as _,
    manifold::{
        self,
        schedule::{ControlTurn, WorkClass},
        task::{Charge, Handler},
    },
    route,
};
use sark_http::request::Id;
use sark_task::{Storage, StreamSlot};
use std::convert::Infallible;

pub(in crate::server::task) fn buffered<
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
    row: Vacant<'row, I, N>,
    (ledger, carrier, turn): Resources<'_, '_, '_, 'd, &credit::Ledger<'_, O>, X>,
    head: RequestHead<Route::Request>,
    start: admit::Start,
    (open, ready): (
        impl FnOnce(credit::Loan<Request<'d, Route::Request>, O>) -> I,
        impl FnOnce(Admitted<'d, Route::Request>) -> I,
    ),
    permit: Option<app::Permit<'turn, 'd>>,
    (app, storage): (&S, A),
) -> ControlTurn<crate::conn::DataBlock>
where
    I: run::Incoming<'d>,
    O: credit::Origin,
    Route: for<'v> manifold::Invoke<'d, S, &'v mut Value<'d, Route, S>, Infallible>,
    X: Plan<'d>,
    X::Report: run::Diagnostics<X::Conn, X::Mode, X::Evidence, TASK>,
    A: StreamSlot<Route::Stream<'d>>,
    A::Owner: response::Stored<'d, X::Conn>,
{
    let body = match start {
        admit::Start::Open(track) => {
            let body = ledger
                .start::<<Route::Request as route::Schema>::Body, Infallible, Infallible>(track);
            row.insert(open(body.product((), head)));
            drop(storage);
            return ControlTurn::idle();
        }
        admit::Start::Finished(empty) => Ready::<'d, Route::Request>::from(empty),
    };
    let call = identify(turn.owner, row.key());
    credit::Mutation::BuildReady.record(&mut turn.mode.body(call));
    let room = WRITABLE || carrier.protocol().queued() < turn.limits.max_outbound_bytes;
    if room
        && let Some(_permit) = permit
        && (WRITABLE || carrier.protocol().is_idle())
    {
        if let Some(observer) = turn.mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        return finish::complete_buffered::<_, Route, _, _, _, N, TASK, METHOD>(
            row, head, body, carrier, app, storage, turn,
        );
    }
    row.insert(ready(slot::Product {
        tag: (),
        prefix: (),
        head,
        body,
    }))
    .move_to_back(WorkClass::Control.egress_lane(!room));
    if let Some(observer) = turn.mode.observer() {
        Transitions::transition(observer, call.stream(), Transition::ResponseReady);
    }
    drop(storage);
    ControlTurn::idle()
}

pub(in crate::server::task) fn launch<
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
    row: Vacant<'row, I>,
    (ledger, carrier, turn): Resources<'_, '_, '_, 'd, &mut credit::Ledger<'_, O>, X>,
    head: RequestHead<Q>,
    id: Id<'d>,
    start: admit::Start,
    (open, done): (
        impl FnOnce(credit::Loan<Product<'d, Q, admit::Open>, O>) -> I,
        impl FnOnce(credit::Loan<Product<'d, Q, admit::Finished>, O>) -> I,
    ),
    (storage, handler): (
        Tasks<'task, 'brand, 'd, Flat, ID, Case, TOTAL>,
        Handler<'_, 'env, 'd, K, S>,
    ),
) -> ControlTurn<crate::conn::DataBlock>
where
    'd: 'env,
    ID: Identity + 'd,
    I: run::Incoming<'d>,
    O: credit::Origin,
    Q: route::Own<'d, Infallible, Infallible>,
    Flat: Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy
        + entry::Variant<Flat, Value = entry::Future<Case, Future, Id<'d>>>
        + Charge<[u32; TOTAL], QUOTA>,
    Future: Fiber<'d>,
    K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
    X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
{
    let fields = match fields::<Q>(head, id) {
        Ok(fields) => fields,
        Err(code) => {
            status::install::<I, X::Conn, _, WORK_LANES, true>(
                row,
                code,
                carrier.protocol().queued() >= turn.limits.max_outbound_bytes,
                turn.mode,
            );
            return ControlTurn::idle();
        }
    };
    match start {
        admit::Start::Open(track) => {
            let body = ledger.open::<Q::Codec, Infallible, Infallible>(id, track);
            row.insert(open(body.product(id, fields)));
            ControlTurn::idle()
        }
        admit::Start::Finished(empty) => {
            let body = ledger.finish::<Q::Codec, Infallible, Infallible>(id, empty);
            storage.finished::<I, Q, O, Future, S, K, X::Fields, X::Mode, QUOTA>(
                row,
                body.product(id, fields),
                done,
                ledger,
                (carrier, turn.mode),
                handler,
            )
        }
    }
}
