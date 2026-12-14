use crate::{
    frame::numbers::ErrorCode,
    server::{
        RequestHead, Vacant, lane,
        response::encode,
        task::{
            Connection, Ready, Value, identify,
            input::{reject, write},
            response, run,
        },
    },
};
use o3::mem::slot;
use sark_core::{
    body::flow,
    http::{field::metadata::section::storage, payload::response::dispatch::Emit},
    life,
    manifold::{self, schedule::ControlTurn, task::StreamSlot},
};
use std::{borrow::BorrowMut, convert::Infallible, mem::MaybeUninit};

pub(in crate::server::task) fn complete_buffered<
    'row,
    'd,
    I,
    Route,
    S,
    X,
    A,
    const N: usize,
    const TASK: bool,
    const METHOD: u8,
>(
    row: Vacant<'row, I, N>,
    head: RequestHead<Route::Request>,
    body: Ready<'d, Route::Request>,
    carrier: &mut Connection<'d, X::Fields, X::Evidence>,
    app: &S,
    storage: A,
    turn: &mut run::Turn<'_, '_, 'd, X>,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: run::Incoming<'d>,
    Route: for<'v> manifold::Invoke<'d, S, &'v mut Value<'d, Route, S>, Infallible>,
    X: lane::Plan<'d>,
    X::Report: run::Diagnostics<X::Conn, X::Mode, X::Evidence, TASK>,
    A: StreamSlot<Route::Stream<'d>>,
    A::Owner: response::Stored<'d, X::Conn>,
{
    use crate::server::task::run::Diagnostics;
    use sark_core::manifold::Invoke;
    let owner = turn.owner;
    let mode = &mut *turn.mode;
    let key = row.key();
    let call = identify(owner, key);
    let mut place = MaybeUninit::uninit();
    let mut value = match flow::Receiver::complete(slot::Vacant::new(&mut place).insert(body)) {
        Ok(value) => value,
        Err(rejected) => {
            let (body, _error) = rejected.into_parts();
            let code = ErrorCode::RefusedStream;
            drop(head);
            drop(body);
            drop(storage);
            reject::close::<_, _, TASK>(carrier.egress(), call, code, mode);
            return ControlTurn::idle();
        }
    };
    let mut place = MaybeUninit::uninit();
    let mut output = response::Output::empty(&mut place, row, life::Outcome::Completed);
    let encoder = encode::Encoder::<X, _, Route, true, METHOD>::new(
        (carrier.egress(), key),
        output.head(),
        None,
        storage,
        turn.clock,
        turn.now.into(),
    );
    let done = 'project: {
        let error = match <Route as Invoke<'d, S, &mut Value<'d, Route, S>, Infallible>>::try_invoke::<
            storage::Bytes,
        >(&head, BorrowMut::borrow_mut(&mut value), app)
        {
            Ok(reply) => break 'project Emit::<'_, 'd, Route, Infallible>::consume(reply, encoder),
            Err(failure) => failure,
        };
        drop(encoder);
        drop(head);
        drop(error);
        drop(value);
        drop(output);
        reject::close::<_, _, TASK>(carrier.egress(), call, ErrorCode::InternalError, mode);
        return ControlTurn::idle();
    };
    drop(head);
    drop(value);
    let prepared = match done {
        Ok(prepared) => prepared,
        Err(error) => {
            drop(output);
            let code = error.code();
            let error = turn.report.failure(mode, call, error);
            reject::close::<_, _, TASK>(carrier.egress(), call, code, mode);
            drop(error);
            return ControlTurn::idle();
        }
    };
    write::commit::<_, X::Evidence, _, _, _, _, N, TASK>(output, prepared, turn.exchange(call))
}
