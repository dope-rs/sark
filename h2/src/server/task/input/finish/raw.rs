use crate::block::Plan;
use crate::{
    conn::{event, machine::streams},
    frame::numbers::{self, ErrorCode},
    server::{
        self, RequestHead, lane,
        response::encode,
        task::{
            self, Connection, Ready, Value, identify,
            input::{reject, write},
            registry, response,
        },
    },
    stream,
};
use dope::{
    core::{driver::route::Identity, executor::task::storage::fixed::schedule},
    manifold::network::listener::conn,
};
use o3::{depot::queue::indexed::lanes::entry, mem::slot};
use sark_core::{
    body::flow,
    life,
    manifold::{
        self,
        schedule::ControlTurn,
        task::response::{State, StreamSlot},
    },
    route,
};
use sark_http::{
    field::metadata::section::storage,
    owner::cause,
    payload::response::dispatch,
};
use std::{
    borrow::{Borrow, BorrowMut},
    convert::Infallible,
    mem,
    ops::ControlFlow,
    ptr::NonNull,
};

/// # Safety
/// Input fields retain their original loans through response consumption.
/// TASK has a disjoint output prefix; the final output layout is admitted.
pub(in crate::server::task) unsafe fn complete_buffered<
    'row,
    'value,
    'd,
    I,
    Route,
    S,
    X,
    A,
    const N: usize,
    Stage: entry::raw::Phase,
    const TASK: bool,
    const METHOD: u8,
>(
    mut row: entry::raw::Slot<'row, stream::Key, I, N, Stage>,
    head: impl Borrow<RequestHead<Route::Request>>,
    body: slot::Occupied<'value, Ready<'d, Route::Request>>,
    carrier: &mut Connection<'d, X::Fields, X::Evidence>,
    app: &S,
    storage: A,
    turn: &mut task::raw::Turn<'_, '_, 'd, X>,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: task::raw::Incoming<'d>,
    Route: for<'v> manifold::Invoke<'d, S, &'v mut Value<'d, Route, S>, Infallible>,
    X: lane::Plan<'d>,
    X::Report: task::raw::Diagnostics<X::Conn, X::Mode, X::Evidence, TASK>,
    A: StreamSlot<Route::Stream<'d>>,
    A::Owner: response::raw::Stored<'d, X::Conn>,
{
    use crate::server::{
        response,
        task::{raw::Diagnostics, response::raw::Output},
    };
    use sark_core::{manifold::Invoke, request::Projection, route::Project};
    const {
        assert!(size_of::<I>() >= size_of::<response::raw::HeadLayout<'d, I::Tag>>());
        assert!(align_of::<I>() >= align_of::<response::raw::HeadLayout<'d, I::Tag>>());
    }
    let owner = turn.owner;
    let mode = &mut *turn.mode;
    let report = &mut *turn.report;
    let key = row.key();
    let call = identify(owner, key);
    let mut value = match flow::raw::Receiver::complete(body) {
        Ok(value) => value,
        Err(rejected) => {
            let (body, _error) = rejected.into_parts();
            let code = ErrorCode::RefusedStream;
            if TASK {
                drop(head);
                drop(body);
                row.into_uninit();
            } else {
                row.into_uninit();
                drop(head);
                drop(body);
            }
            drop(storage);
            reject::raw::close::<_, _, TASK>(carrier.egress(), call, code, mode);
            return ControlTurn::idle();
        }
    };
    let mut local = mem::MaybeUninit::<response::Head<'d>>::uninit();
    let dest = if TASK {
        unsafe { response::raw::HeadLayout::<I::Tag>::head::<I>(row.as_mut_ptr()) }
    } else {
        NonNull::from(&mut local).cast()
    };
    let mut target = response::Head::new(
        unsafe { slot::raw::Adopt::vacant(dest.as_ptr()) },
        State::Complete(life::Outcome::Completed),
        response::Count::Pending,
    );
    let encoder = unsafe {
        encode::raw::Encoder::<_, X::Mode, _, X::Conn, Route, true, true, METHOD>::new(
            (carrier.egress(), key),
            target.get_mut(),
            None,
            storage,
            turn.clock,
            turn.now.into(),
        )
    };
    let done = 'project: {
        let view = <<Route::Request as route::Schema>::Head as Projection<Route::Request>>::borrow::<
            storage::Bytes,
        >(Borrow::borrow(&head));
        let error =
            match <Route::Request as Project<'d, &mut Value<'d, Route, S>, Infallible>>::try_view(
                &view,
                BorrowMut::borrow_mut(&mut value),
            ) {
                Ok(request) => {
                    break 'project <_ as dispatch::Emit<'_, 'd, Route, Infallible>>::consume(
                        <Route as Invoke<'d, S, &mut Value<'d, Route, S>, Infallible>>::invoke(
                            request, app,
                        ),
                        encoder,
                    );
                }
                Err(error) => error,
            };
        drop(encoder);
        drop(view);
        if TASK {
            drop(head);
            drop(error);
            drop(value);
            drop(target);
            row.into_uninit();
        } else {
            row.into_uninit();
            drop(head);
            drop(error);
            drop(value);
            drop(target);
        }
        reject::raw::close::<_, _, TASK>(
            carrier.egress(),
            call,
            numbers::ErrorCode::InternalError,
            mode,
        );
        return ControlTurn::idle();
    };
    drop(head);
    drop(value);
    if TASK {
        target.into_uninit();
    } else {
        let dest = unsafe { response::raw::HeadLayout::<I::Tag>::head::<I>(row.as_mut_ptr()) };
        unsafe { dest.as_ptr().write(target.into_inner()) };
    }
    let output = unsafe { Output::initialized(row) };
    let (prepared, stored) = match done {
        Ok(Ok(parts)) => parts,
        Ok(Err((writer, error))) => {
            return unsafe {
                write::raw::head::<_, X::Evidence, _, _, _, Infallible, N, Stage, false, TASK, false>(
                    output,
                    writer,
                    Err(error),
                    owner,
                    ControlFlow::Break(life::Outcome::Completed),
                    mode,
                    report,
                )
            };
        }
        Err(error) => {
            drop(output);
            let code = error.code();
            let error = report.failure(mode, call, error);
            reject::raw::close::<_, _, TASK>(carrier.egress(), call, code, mode);
            drop(error);
            return ControlTurn::idle();
        }
    };
    unsafe {
        write::raw::commit::<_, X::Evidence, _, _, _, _, N, Stage, false, TASK>(
            output,
            prepared,
            stored,
            owner,
            life::Outcome::Completed,
            mode,
            report,
        )
    }
}

pub(in crate::server::task) unsafe fn complete<
    'slot,
    'reg,
    'row,
    'd,
    ID,
    I,
    T,
    X,
    Flat,
    Queue,
    const N: usize,
    Stage: entry::raw::Phase,
>(
    output: response::raw::Output<'row, 'd, I, 9, Stage, true, false>,
    ready: streams::Writer<'_, 'd, Plan, true>,
    vacant: schedule::raw::Vacant<'slot, 'd, Flat, server::Target<'d, ID>, Queue>,
    binding: registry::Entry<'reg, T>,
    quota: [&mut u32; N],
    turn: &mut task::raw::Turn<'_, '_, 'd, X>,
) -> ControlTurn<crate::conn::DataBlock>
where
    ID: Identity + 'd,
    X: lane::Plan<'d, Conn = conn::Id<'d, ID>>,
    I: task::raw::Incoming<'d>,
    Queue: schedule::raw::Placement<'slot, 'd, Source = server::Target<'d, ID>>,
{
    let key = output.key();
    let (mut writer, progress) = ready.commit();
    let progress = match progress {
        Ok(progress) => progress,
        Err(ref error) => {
            drop(output);
            let _ = writer.clear();
            let call = identify(turn.owner, key);
            let code = task::raw::failure(turn, call, error);
            task::raw::release::<ID, T, _, _, N>(vacant, binding, quota);
            if let Some(retired) = writer.reset::<event::Retirement>(code) {
                retired.release(turn.mode, turn.owner, cause::Staging::Reset);
            }
            call.retire(turn.mode, life::Outcome::Rejected);
            return ControlTurn::idle();
        }
    };
    task::raw::release::<ID, T, _, _, N>(vacant, binding, quota);
    unsafe {
        write::raw::head::<_, event::Retirement, _, _, _, Infallible, 9, Stage, false, true, false>(
            output,
            writer,
            Ok(progress),
            turn.owner,
            ControlFlow::Break(life::Outcome::Completed),
            turn.mode,
            turn.report,
        )
    }
}
