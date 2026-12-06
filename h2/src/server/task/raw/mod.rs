mod incoming;
mod opening;
mod queued;
mod requests;
mod select;
mod streams;
mod turn;
mod worker;

use crate::server::task::{
    input::reject,
    works::{self, queued_flow},
};
pub use incoming::Incoming;
pub use opening::Opening;
pub use queued::Queued;
pub use requests::Requests;
pub use select::Select;
pub use streams::Streams;
pub use turn::Turn;
pub use worker::Worker;

use crate::{
    conn::event,
    frame::numbers,
    server::{
        self, Target,
        app::{Diagnostic, Response, respond},
        payload, response,
        task::{Connection, Pool, identify, registry, timers::Transitions},
    },
    stream,
};
use dope::{
    core::{
        driver::{Local, route::Identity, schedule::app::step::Flow},
        executor::task::{
            Stream,
            storage::fixed::{self, schedule},
        },
    },
    manifold::network::listener::conn,
};
use o3::{
    base::num::Epoch,
    depot::{arena::slab::external, map::direct, queue::indexed::lanes::entry},
    mem::slot,
};
use sark_core::{
    body::{self, credit},
    deadline::timeline::Transition,
    life::{self, exchange, mode, owners},
    manifold::{
        schedule::{ControlTurn, DataTurn, WorkClass},
        stream::Boundary,
        task,
    },
};
use sark_http::{
    field::metadata::section::rules, method::Method, owner::cause,
    payload::response::dispatch::chunk::Chunk,
};
use std::{convert::Infallible, fmt::Debug, pin::Pin, task::Poll};

pub struct Guarded<'method, Tag> {
    pub method: &'method Method,
    pub waiting: [Tag; 2],
    pub admitted: [Tag; 2],
}

pub struct Batch<'a, 'meta, 'work, 'd, I, ID: Identity + 'd, F: rules::Policy, M, P, T> {
    pub book: &'a mut Requests<I, 9>,
    pub native: &'a mut Connection<'d, F>,
    pub turn: &'a mut Turn<'meta, 'work, 'd, conn::Id<'d, ID>, M, P>,
    pub table: &'a mut registry::Table,
    pub index: &'a mut direct::Table<stream::Key, T>,
    pub sent: bool,
}

pub struct Input<
    'a,
    'account,
    'meta,
    'work,
    'd,
    R,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    Owner,
    M,
    P,
> {
    pub row: R,
    pub ledger: &'a mut credit::raw::Ledger<'account, O>,
    pub native: &'a mut Connection<'d, F, E>,
    pub turn: &'a mut Turn<'meta, 'work, 'd, Owner, M, P>,
}

/// # Safety
/// Only the held Body selected by the original committed stream may resume.
pub unsafe trait BodyResume<'d, ID: Identity + 'd>: Sized {
    /// # Safety
    /// The original Streaming output owns this task's held Body permission.
    unsafe fn resume<'slot>(
        entry: schedule::raw::Record<
            'slot,
            'd,
            Self,
            Target<'d, ID>,
            schedule::raw::Attached<'slot, 'd, Target<'d, ID>>,
        >,
    );

    /// # Safety
    /// The case must name this dequeued body and the tags must select its chunk and end rows.
    unsafe fn poll_body<'plane, 'call, 'turn, I, M, P, F, S, Case, Tag: Copy, const N: usize>(
        batch: &mut Batch<
            '_,
            '_,
            '_,
            'd,
            I,
            ID,
            F,
            M,
            P,
            fixed::Id<'_, 'd, ID, external::Key<Epoch>>,
        >,
        item: schedule::raw::Item<'plane, 'turn, 'd, Self, Target<'d, ID>, Target<'d, ID>, Case>,
        driver: &'call mut Local<'d>,
        quota: [&mut u32; N],
        body_tag: Tag,
        end_tag: Tag,
    ) -> (Flow, ControlTurn<crate::conn::DataBlock>)
    where
        I: Incoming<'d>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
        'd: 'call,
        'turn: 'call,
        S: Stream<'d>,
        Case: Copy + schedule::raw::Variant<Self, Value = task::Body<Case, S>>,
        S::Item: TryInto<Chunk<'d>>,
        <S::Item as TryInto<Chunk<'d>>>::Error: Debug,
    {
        use sark_http::owner;

        const {
            assert!(N <= 1);
        }
        let (mut selected, mut context, permit) = item.into_parts(driver);
        let book = &mut *batch.book;
        let carrier = &mut *batch.native;
        let turn = &mut *batch.turn;
        let table = &mut *batch.table;
        let index = &mut *batch.index;
        let output = {
            let mut value = selected.parts_mut().0.value();
            // SAFETY: these are disjoint fields of the retained initialized Body.
            // Only stream is pinned; it stays at its original address until Drop.
            let value = unsafe { value.as_mut().get_unchecked_mut() };
            if value.held {
                Poll::Pending
            } else {
                let admitted = context.admitted(permit);
                match unsafe { admitted.advance(Pin::new_unchecked(&mut value.stream)) } {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(Some(item)) => {
                        value.held = true;
                        Poll::Ready(Some(item.try_into()))
                    }
                    Poll::Ready(None) => Poll::Ready(None),
                }
            }
        };
        let requeue = context.into_requeue();
        let item = match output {
            Poll::Pending => {
                return works::pending(selected, requeue, index, turn.owner, turn.mode);
            }
            Poll::Ready(item) => item,
        };
        let queue = selected.parts_mut().0.owners();
        batch.sent = true;
        let control = if let Some(item) = item {
            let mut entry = selected.into_parts().0.idle();
            let target = *entry.target();
            let stream = target.stream();
            let Some(binding) = table.entry(index, stream) else {
                drop(item);
                drop(entry);
                return (queued_flow(queue, turn.owner, false), ControlTurn::idle());
            };
            let chunk = match item {
                Ok(chunk) => chunk,
                Err(error) => {
                    let call = identify(turn.owner, stream);
                    respond(turn.mode, call, &error, turn.report);
                    drop(error);
                    // SAFETY: The resumed Source returned its preceding output row before retirement.
                    response::raw::retire::<_, _, true, false>(
                        carrier.egress(),
                        turn.owner,
                        stream,
                        turn.mode,
                        numbers::ErrorCode::InternalError,
                    );
                    binding.discard();
                    task::Quota::new(quota).discard(entry);
                    call.retire(turn.mode, life::Outcome::Rejected);
                    return (Flow::Yield, ControlTurn::idle());
                }
            };
            let blocked = (carrier.protocol().queued() >= turn.limits.max_outbound_bytes)
                .then_some(crate::conn::DataBlock::Egress);
            let mut vacant = match book.requests.try_vacant(stream) {
                Ok(vacant) => vacant,
                Err(failure) => {
                    drop(chunk);
                    book.retire(carrier, stream, turn, reject::raw::rejected(failure));
                    binding.discard();
                    task::Quota::new(quota).discard(entry);
                    identify(turn.owner, stream).retire(turn.mode, life::Outcome::Rejected);
                    return (Flow::Yield, ControlTurn::idle());
                }
            };
            let target = vacant.as_mut_ptr();
            let acquired = unsafe {
                response::raw::BodyLayout::<Tag>::chunk::<_, conn::Id<'d, ID>, M>(
                    target, body_tag, chunk,
                )
            };
            let incoming = unsafe { vacant.assume_init() };
            let control = ControlTurn::from_step(
                blocked.map_or(DataTurn::Progress(WorkClass::Data), DataTurn::Blocked),
                WorkClass::Data,
            )
            .apply(incoming);
            if !acquired.is_empty() {
                owners::Projection::new(turn.mode).apply(owner::Effect::new(
                    identify(turn.owner, stream),
                    acquired,
                    owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
                ));
            }
            drop(entry);
            control
        } else {
            let stream = task::Quota::new(quota)
                .discard(selected.into_parts().0)
                .stream();
            if let Some(binding) = table.entry(index, stream) {
                binding.discard();
                let blocked = (carrier.protocol().queued() >= turn.limits.max_outbound_bytes)
                    .then_some(crate::conn::DataBlock::Egress);
                let mut vacant = match book.requests.try_vacant(stream) {
                    Ok(vacant) => vacant,
                    Err(failure) => {
                        book.retire(carrier, stream, turn, reject::raw::rejected(failure));
                        identify(turn.owner, stream).retire(turn.mode, life::Outcome::Rejected);
                        return (Flow::Yield, ControlTurn::idle());
                    }
                };
                // SAFETY: End is payload-free; the Source and registry have already retired.
                unsafe { vacant.as_mut_ptr().as_ptr().cast::<Tag>().write(end_tag) };
                let incoming = unsafe { vacant.assume_init() };
                ControlTurn::from_step(
                    blocked.map_or(DataTurn::Progress(WorkClass::Control), DataTurn::Blocked),
                    WorkClass::Control,
                )
                .apply(incoming)
            } else {
                ControlTurn::idle()
            }
        };
        (queued_flow(queue, turn.owner, false), control)
    }
}

fn progress<C: Copy, M>(call: exchange::Id<C, stream::Key>, boundary: Boundary, mode: &mut M)
where
    M: life::Mode<C, stream::Key, Observer: Transitions>,
{
    if let Some(observer) = mode.observer() {
        Transitions::transition(observer, call.stream(), Transition::BodyProgress);
    }
    if matches!(boundary, Boundary::End) {
        mode.observe(life::Event::InputFinished(call));
    }
}

unsafe fn discard_finished<
    'd,
    B: body::Release,
    I,
    O: credit::Origin,
    C: Copy,
    M,
    const N: usize,
    const DATA: usize,
>(
    mut input: server::Selected<'_, '_, I, O, N>,
    data: [event::raw::DataPayload<'d>; DATA],
    boundary: Boundary,
    ledger: &mut credit::raw::Ledger<'_, O>,
    call: exchange::Id<C, stream::Key>,
    mode: &mut M,
) -> Option<numbers::ErrorCode>
where
    M: life::Mode<C, stream::Key, Observer: Transitions>,
{
    const { assert!(DATA <= 1) };
    if DATA == 0 {
        input.into_uninit();
        return None;
    }
    progress(call, boundary, mode);
    for data in data {
        data.discard();
    }
    let original = input.as_mut_ptr();
    let pointer = unsafe { (*original.as_ptr()).as_mut_ptr() }.cast::<B>();
    let value = unsafe { input.project(pointer) };
    let row = unsafe { original.as_ptr().read() };
    Some(unsafe {
        release_request(
            row,
            value,
            ledger,
            call,
            mode,
            numbers::ErrorCode::ProtocolError,
        )
    })
}

pub(in crate::server) unsafe fn release_request<
    I,
    B,
    O,
    Owner: Copy,
    M,
    const N: usize,
    const LIVE: bool,
>(
    row: entry::raw::Slot<'_, stream::Key, I, N, LIVE>,
    value: credit::raw::Loan<slot::Occupied<'_, B>, O>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    call: exchange::Id<Owner, stream::Key>,
    mode: &mut M,
    code: numbers::ErrorCode,
) -> numbers::ErrorCode
where
    B: body::Release,
    O: credit::Origin,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
{
    row.into_uninit();
    match value.release().try_abandon(ledger, &mut mode.body(call)) {
        Ok(()) => code,
        Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
    }
}

pub(in crate::server) fn failure<C: Copy, M, P>(
    turn: &mut Turn<'_, '_, '_, C, M, P>,
    call: exchange::Id<C, stream::Key>,
    error: &crate::conn::Error,
) -> numbers::ErrorCode
where
    M: life::Mode<C, stream::Key>,
    P: Response<exchange::Id<C, stream::Key>>,
{
    let code = error.code();
    respond(turn.mode, call, error, turn.report);
    code
}

pub(in crate::server) fn release<'slot, 'reg, 'd, ID, T, Flat, Queue, const N: usize>(
    vacant: schedule::raw::Vacant<'slot, 'd, Flat, Target<'d, ID>, Queue>,
    task: registry::Entry<'reg, T>,
    quota: [&mut u32; N],
) where
    ID: Identity + 'd,
    Queue: schedule::raw::Placement<'slot, 'd, Source = Target<'d, ID>>,
{
    task.discard();
    task::Quota::new(quota).release(vacant);
}

pub enum Outcome {
    Idle,
    Ingress,
}

pub trait Diagnostics<C: Copy, M, E: event::Evidence, const TASK: bool>:
    Response<exchange::Id<C, stream::Key>>
{
    type Retained;
    fn failure(
        &mut self,
        mode: &mut M,
        call: exchange::Id<C, stream::Key>,
        error: crate::conn::Error,
    ) -> Self::Retained
    where
        Self: Sized,
        M: life::Mode<C, stream::Key>,
    {
        if TASK {
            respond(mode, call, &error, self);
        }
        self.after(call, error)
    }
    fn after(
        &mut self,
        call: exchange::Id<C, stream::Key>,
        error: crate::conn::Error,
    ) -> Self::Retained;
    fn retired(&mut self, mode: &mut M, owner: C, value: Option<E::Retired>);
}

impl<C, M, P> Diagnostics<C, M, event::Retirement, true> for P
where
    C: Copy,
    M: life::Mode<C, stream::Key>,
    P: Response<exchange::Id<C, stream::Key>>,
{
    type Retained = crate::conn::Error;
    fn after(
        &mut self,
        _: exchange::Id<C, stream::Key>,
        error: crate::conn::Error,
    ) -> crate::conn::Error {
        error
    }
    fn retired(&mut self, mode: &mut M, owner: C, value: Option<event::Retirement>) {
        if let Some(value) = value {
            value.release(mode, owner, cause::Staging::Reset);
        }
    }
}

impl<C: Copy, E: event::Evidence, P> Diagnostics<C, mode::Disabled, E, false> for P
where
    P: Diagnostic<Infallible, C>,
{
    type Retained = ();
    fn after(&mut self, call: exchange::Id<C, stream::Key>, error: crate::conn::Error) {
        use server::app::Error;

        self.diagnostic(call.connection(), Error::Connection(error));
    }
    fn retired(&mut self, _: &mut mode::Disabled, _: C, value: Option<E::Retired>) {
        drop(value);
    }
}
