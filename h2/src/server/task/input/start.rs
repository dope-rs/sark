use crate::server::response::opening::Opening;
use crate::{
    conn::event,
    server::{
        RequestHead, Target, Vacant,
        lane::Plan,
        response::status,
        task::{
            Admitted, Phase, Product, Ready, Request, Resources, Tasks, Value, WORK_LANES,
            identify,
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
use o3::mem::slot;
use sark_core::{
    body::{admit, credit},
    life::Mode as _,
    manifold::{
        self,
        schedule::{ControlTurn, WorkClass},
        task::{Charge, Handler, Storage, StreamSlot, entry},
    },
    request::Id,
    route,
};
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
    const CASE: usize,
>(
    row: Vacant<'row, I, N>,
    (ledger, carrier, turn): Resources<'_, '_, '_, 'd, &credit::Ledger<'_, O>, X>,
    head: RequestHead<Route::Request>,
    start: admit::Start,
    permit: Option<app::Permit<'turn, 'd>>,
    (app, storage): (&S, A),
) -> ControlTurn<crate::conn::DataBlock>
where
    I: run::Incoming<'d>
        + Opening<CASE, credit::Loan<Request<'d, Route::Request>, O>>
        + Phase<CASE, Admitted<'d, Route::Request>>,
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
            row.insert(I::from_open(body.product((), head)));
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
        turn.reply_ready(call.stream());
        return finish::complete_buffered::<_, Route, _, _, _, N, TASK, METHOD>(
            row, head, body, carrier, app, storage, turn,
        );
    }
    row.insert(I::from_end(slot::Product {
        tag: (),
        prefix: (),
        head,
        body,
    }))
    .move_to_back(WorkClass::Control.egress_lane(!room));
    turn.reply_ready(call.stream());
    drop(storage);
    ControlTurn::idle()
}

pub(in crate::server::task) fn launch<
    'row,
    'task,
    'env,
    'd,
    ID,
    I,
    Q,
    O,
    P,
    Case,
    Future,
    S,
    K,
    X,
    const TOTAL: usize,
    const QUOTA: usize,
    const CASE: usize,
>(
    row: Vacant<'row, I>,
    (ledger, carrier, turn): Resources<'_, '_, '_, 'd, &mut credit::Ledger<'_, O>, X>,
    head: RequestHead<Q>,
    id: Id<'d>,
    start: admit::Start,
    (storage, handler): (
        Tasks<'task, 'd, P, ID, Case, TOTAL>,
        Handler<'_, 'env, 'd, K, S>,
    ),
) -> ControlTurn<crate::conn::DataBlock>
where
    'd: 'env,
    ID: Identity + 'd,
    I: run::Incoming<'d>
        + Opening<CASE, credit::Loan<Product<'d, Q, admit::Open>, O>>
        + Phase<CASE, credit::Loan<Product<'d, Q, admit::Finished>, O>>,
    O: credit::Origin,
    Q: route::Own<'d, Infallible, Infallible>,
    P: entry::Scope<'d, Target = Target<'d, ID>>,
    P::Value: Storage<Quotas = [u32; TOTAL]> + From<entry::Future<Case, Future, Id<'d>>>,
    Case: Charge<[u32; TOTAL], QUOTA>,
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
            row.insert(I::from_open(body.product(id, fields)));
            ControlTurn::idle()
        }
        admit::Start::Finished(empty) => {
            let body = ledger.finish::<Q::Codec, Infallible, Infallible>(id, empty);
            storage.finished::<I, Q, O, Future, S, K, X::Fields, X::Mode, QUOTA, CASE>(
                row,
                body.product(id, fields),
                ledger,
                (carrier, turn.mode),
                handler,
            )
        }
    }
}
