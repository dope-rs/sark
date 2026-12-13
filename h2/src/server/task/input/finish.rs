use crate::block::Plan;
use crate::{
    conn::{event, machine::streams},
    frame::numbers::{self, ErrorCode},
    server::{
        RequestHead, Vacant, lane,
        response::encode,
        task::{
            Connection, Ready, Value, WORK_LANES, identify,
            input::{reject, write},
            registry, response, run,
        },
    },
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::mem::slot;
use sark_core::{
    body::flow,
    life,
    manifold::{self, schedule::ControlTurn, task::response::StreamSlot},
};
use sark_http::{field::metadata::section::storage, owner::cause};
use std::{borrow::BorrowMut, convert::Infallible, mem::MaybeUninit, ops::ControlFlow};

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
    let mut output = response::Output::empty(row, life::Outcome::Completed);
    let encoder = encode::Encoder::<_, X::Mode, _, X::Conn, Route, true, METHOD>::new(
        (carrier.egress(), key),
        output.head(),
        None,
        storage,
        turn.clock,
        turn.now.into(),
    );
    let done = 'project: {
        let (error, encoder) =
            match <Route as Invoke<'d, S, &mut Value<'d, Route, S>, Infallible>>::serve::<
                storage::Bytes,
                _,
            >(&head, BorrowMut::borrow_mut(&mut value), app, encoder)
            {
                Ok(done) => break 'project done,
                Err(failure) => failure,
            };
        drop(encoder);
        drop(head);
        drop(error);
        drop(value);
        drop(output);
        reject::close::<_, _, TASK>(
            carrier.egress(),
            call,
            numbers::ErrorCode::InternalError,
            mode,
        );
        return ControlTurn::idle();
    };
    drop(head);
    drop(value);
    let (prepared, stored) = match done {
        Ok(Ok(parts)) => parts,
        Ok(Err((writer, error))) => {
            return write::head::<_, X::Evidence, _, _, _, Infallible, N, _, false, TASK>(
                output,
                writer,
                Err(error),
                turn.exchange(call),
                ControlFlow::Break(life::Outcome::Completed),
            );
        }
        Err(error) => {
            drop(output);
            let code = error.code();
            let error = turn.report.failure(mode, call, error);
            reject::close::<_, _, TASK>(carrier.egress(), call, code, mode);
            drop(error);
            return ControlTurn::idle();
        }
    };
    write::commit::<_, X::Evidence, _, _, _, _, N, _, false, TASK>(
        output,
        prepared,
        stored,
        turn.exchange(call),
        life::Outcome::Completed,
    )
}

pub(in crate::server::task) fn complete<
    'reg,
    'row,
    'd,
    ID,
    I,
    T,
    X,
    const N: usize,
    Stage: response::Finish,
>(
    output: response::Output<'row, 'd, I, WORK_LANES, Stage, true, false>,
    ready: streams::Writer<'_, 'd, Plan, true>,
    binding: registry::Entry<'reg, T>,
    quota: [&mut u32; N],
    turn: &mut run::Turn<'_, '_, 'd, X>,
) -> ControlTurn<crate::conn::DataBlock>
where
    ID: Identity + 'd,
    X: lane::Plan<'d, Conn = conn::Id<'d, ID>>,
    I: run::Incoming<'d>,
{
    let call = identify(turn.owner, output.key());
    let (writer, progress) = ready.commit();
    let progress = match progress {
        Ok(progress) => progress,
        Err(ref error) => {
            drop(output);
            let code = run::failure(turn, call, error);
            run::release(binding, quota);
            if let Some(retired) = writer.reset::<event::Retirement>(code) {
                retired.release(turn.mode, turn.owner, cause::Staging::Reset);
            }
            call.retire(turn.mode, life::Outcome::Rejected);
            return ControlTurn::idle();
        }
    };
    run::release(binding, quota);
    write::head::<_, event::Retirement, _, _, _, Infallible, WORK_LANES, Stage, false, true>(
        output,
        writer,
        Ok(progress),
        turn.exchange(call),
        ControlFlow::Break(life::Outcome::Completed),
    )
}
