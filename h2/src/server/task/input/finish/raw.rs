use crate::{
    conn::{event, machine::streams, outputs::headers::Encoded},
    frame::numbers::{self, ErrorCode},
    server::{
        self, RequestHead,
        app::Response,
        response::encode,
        task::{
            self, Connection, identify,
            input::{reject, write},
            registry, response,
            timers::Transitions,
        },
    },
    stream,
};
use dope::{
    core::{driver::route::Identity, executor::task::storage::fixed::schedule},
    manifold::network::listener::conn,
};
use o3::{
    buffer::{resident, storage::Shared},
    depot::queue::indexed::lanes::entry,
    mem::slot,
};
use sark_core::{
    body::{admit, flow},
    life::{self, exchange},
    manifold::{
        self,
        schedule::ControlTurn,
        task::response::{State, StreamSlot},
    },
    route,
};
use sark_http::{
    field::metadata::section::{rules, storage},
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
/// The original row owns its input loans and final output; TASK has a disjoint output prefix.
/// Work and idle-header admissions retain this connection loan.
pub(in crate::server) unsafe fn execute<
    'row,
    'd,
    I,
    Q,
    C,
    Route,
    S,
    H,
    V,
    F,
    E,
    Owner: Copy,
    M,
    P,
    A,
    const N: usize,
    const LIVE: bool,
    const TASK: bool,
>(
    mut row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
    head: H,
    mut value: V,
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
    H: Borrow<RequestHead<Q>>,
    V: BorrowMut<<C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>>,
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
    use crate::server::{response, task::response::raw::Output};
    use sark_core::{manifold::Invoke, request::Projection, route::Project};
    const {
        assert!(size_of::<I>() >= size_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
        assert!(align_of::<I>() >= align_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
    }
    let key = row.key();
    let call = identify(owner, key);
    let mut local = mem::MaybeUninit::<response::Head<'d>>::uninit();
    let dest = if TASK {
        unsafe { response::raw::HeadLayout::<I::HeadTag>::head::<I>(row.as_mut_ptr()) }
    } else {
        NonNull::from(&mut local).cast()
    };
    let mut target = response::Head::new(
        unsafe { slot::raw::Vacant::new(&mut *dest.as_ptr().cast::<mem::MaybeUninit<_>>()) },
        State::Complete(life::Outcome::Completed),
        response::Count::Pending,
    );
    let encoder = unsafe {
        encode::raw::Encoder::<_, M, _, Owner, true>::new(
            (&mut *carrier, key),
            target.get_mut(),
            None,
            storage,
        )
    };
    let done = 'project: {
        let view = <Q::Head as Projection<Q>>::borrow::<storage::Bytes>(Borrow::borrow(&head));
        let error = match <Q as Project<
            'd,
            &mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >>::try_view(&view, BorrowMut::borrow_mut(&mut value))
        {
            Ok(request) => {
                break 'project <_ as dispatch::Response<'_, 'd, Route, Infallible>>::consume(
                    <Route as Invoke<
                        'd,
                        S,
                        &mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                        Infallible,
                    >>::invoke(request, app),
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
            drop(row.into_uninit());
        } else {
            let vacant = row.into_uninit();
            drop(head);
            drop(error);
            drop(value);
            drop(target);
            drop(vacant);
        }
        reject::raw::close::<_, _, _, _, TASK>(
            carrier,
            call,
            numbers::ErrorCode::InternalError,
            mode,
        );
        return ControlTurn::idle();
    };
    drop(head);
    drop(value);
    if TASK {
        drop(target.into_uninit());
    } else {
        let dest = unsafe { response::raw::HeadLayout::<I::HeadTag>::head::<I>(row.as_mut_ptr()) };
        unsafe { dest.as_ptr().write(target.into_inner()) };
    }
    let output = unsafe { Output::initialized(row) };
    let (prepared, stored) = match done {
        Ok(Ok(parts)) => parts,
        Ok(Err((writer, error))) => {
            return unsafe {
                write::raw::head::<_, _, _, _, _, _, Infallible, N, LIVE, false, TASK, false>(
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
            reject::raw::close::<_, _, _, _, TASK>(carrier, call, code, mode);
            drop(error);
            return ControlTurn::idle();
        }
    };
    unsafe {
        write::raw::commit::<_, _, _, _, _, _, _, N, LIVE, false, TASK>(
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

/// # Safety
/// Input fields retain their original loans through response consumption.
/// TASK has a disjoint output prefix; the final output layout is admitted.
pub(in crate::server::task) unsafe fn complete_buffered<
    'row,
    'value,
    'd,
    I,
    Q,
    C,
    Route,
    S,
    H,
    F,
    E,
    Owner: Copy,
    M,
    P,
    A,
    const N: usize,
    const LIVE: bool,
    const TASK: bool,
>(
    row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
    head: H,
    body: slot::Occupied<
        'value,
        flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered, C::Parts>,
    >,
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
    H: Borrow<RequestHead<Q>>,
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
    let call = identify(owner, row.key());
    let value = match flow::raw::Receiver::complete(body) {
        Ok(value) => value,
        Err(rejected) => {
            let (body, _error) = rejected.into_parts();
            let code = ErrorCode::RefusedStream;
            if TASK {
                drop(head);
                drop(body);
                drop(row.into_uninit());
            } else {
                let vacant = row.into_uninit();
                drop(head);
                drop(body);
                drop(vacant);
            }
            drop(storage);
            reject::raw::close::<_, _, _, _, TASK>(carrier, call, code, mode);
            return ControlTurn::idle();
        }
    };
    unsafe {
        execute::<I, Q, C, Route, S, _, _, F, E, Owner, M, P, A, N, LIVE, TASK>(
            row, head, value, carrier, owner, app, storage, mode, report,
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
    F,
    M,
    P,
    Flat,
    Queue,
    const N: usize,
    const LIVE: bool,
>(
    output: response::raw::Output<'row, 'd, I, 9, LIVE, true, false>,
    ready: streams::Writer<
        '_,
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        event::Retirement,
        NonNull<Encoded>,
    >,
    vacant: schedule::raw::Vacant<'slot, 'd, Flat, server::Target<'d, ID>, Queue>,
    binding: registry::Entry<'reg, T>,
    quota: [&mut u32; N],
    turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
) -> ControlTurn<crate::conn::DataBlock>
where
    ID: Identity + 'd,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    I: task::raw::Incoming<'d>,
    F: rules::Policy,
    Queue: schedule::raw::Placement<'slot, 'd, Source = server::Target<'d, ID>>,
{
    let key = output.key();
    let (mut writer, progress) = ready.commit();
    let progress = match progress {
        Ok(progress) => progress.map_break(|_| crate::conn::DataBlock::Egress),
        Err(error) => {
            drop(output);
            let _ = writer.clear();
            let code = task::raw::failure::<ID, T, M, P, _, _, N>(
                vacant, binding, quota, key, &error, turn,
            );
            if let Some(retired) = writer.reset::<event::Retirement>(code) {
                retired.release(turn.mode, turn.owner, cause::Staging::Reset);
            }
            identify(turn.owner, key).retire(turn.mode, life::Outcome::Rejected);
            return ControlTurn::idle();
        }
    };
    task::raw::release::<ID, T, _, _, N>(vacant, binding, quota);
    unsafe {
        write::raw::head::<_, _, _, _, _, _, Infallible, 9, LIVE, false, true, false>(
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
