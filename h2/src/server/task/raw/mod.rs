mod incoming;
mod queued;
mod removed;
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
pub use queued::Queued;
pub use removed::Removed;
pub use requests::Requests;
pub use select::Select;
pub use streams::Streams;
pub use turn::Turn;
pub use worker::Worker;

use crate::{
    conn::event,
    frame::numbers,
    server::{
        self,
        app::{Diagnostic, Response, respond},
        response,
        task::{Connection, identify, registry, timers::Transitions},
    },
    stream,
};
use dope::{
    core::{
        driver::{
            route::Identity,
            schedule::app::{self, step::Flow},
        },
        executor::task::{
            Stream,
            context::Context,
            storage::fixed::{
                self,
                schedule::{self, ready::owned},
            },
        },
    },
    manifold::network::listener::conn,
};
use o3::{
    base::num::Epoch,
    depot::{arena::slab::external, map::direct, queue::indexed::lanes::entry},
    mem::{Lease, lease, slot},
};
use sark_core::{
    body::{self, credit},
    life::{self, exchange, mode, owners},
    manifold::{
        schedule::{ControlTurn, DataTurn, Records, Runtime, WorkClass},
        task,
    },
};
use sark_http::{
    field::metadata::section::rules, owner::cause, payload::response::dispatch::chunk::Chunk,
};
use std::{convert::Infallible, fmt::Debug, pin::Pin, task::Poll};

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
            server::Target<'d, ID>,
            schedule::raw::Attached<'slot, 'd, server::Target<'d, ID>>,
        >,
    );

    unsafe fn poll_body<
        'plane,
        'call,
        'turn,
        I,
        M,
        P,
        F,
        S,
        Case: Copy,
        Tag: Copy,
        const N: usize,
    >(
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        mut selected: Lease<
            schedule::raw::Record<
                'plane,
                'd,
                Self,
                server::Target<'d, ID>,
                owned::Dequeued<'plane, 'd, server::Target<'d, ID>>,
                Case,
            >,
            lease::Open,
        >,
        mut context: Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        quota: [&mut u32; N],
        body_tag: Tag,
        end_tag: Tag,
        sent: &mut bool,
        requests: &mut Runtime<stream::Key, I, crate::conn::DataBlock, 9>,
        account: &mut credit::raw::Account,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'_, 'd, ID, external::Key<Epoch>>>,
        carrier: &mut Connection<'d, F>,
        limits: &server::Config,
    ) -> (Flow, ControlTurn<crate::conn::DataBlock>)
    where
        I: Incoming<'d>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
        'd: 'call,
        'turn: 'call,
        S: Stream<'d>,
        Case: schedule::raw::Variant<Self, Value = task::Body<Case, S>>,
        S::Item: TryInto<Chunk<'d>>,
        <S::Item as TryInto<Chunk<'d>>>::Error: Debug,
    {
        use sark_http::owner;

        const {
            assert!(N <= 1);
        }
        let output = {
            let mut value = selected.parts_mut().0.value();
            // SAFETY: these are disjoint fields of the retained initialized Body.
            // Only stream is pinned; it stays at its original address until Drop.
            let value = unsafe { value.as_mut().get_unchecked_mut() };
            let admitted = context.admitted(permit);
            if value.held {
                drop(admitted);
                Poll::Pending
            } else {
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
        let requeue = context.take_requeue();
        drop(context);
        let item = match output {
            Poll::Pending => {
                return works::pending(selected, requeue, index, turn.owner, turn.mode);
            }
            Poll::Ready(item) => item,
        };
        let queue = selected.parts_mut().0.owners();
        *sent = true;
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
                    response::raw::retire::<_, _, _, _, true, false>(
                        carrier,
                        turn.owner,
                        stream,
                        turn.mode,
                        numbers::ErrorCode::InternalError,
                    );
                    binding.discard();
                    let _ = entry.discard();
                    for left in quota {
                        *left += 1;
                    }
                    call.retire(turn.mode, life::Outcome::Rejected);
                    return (Flow::Yield, ControlTurn::idle());
                }
            };
            let blocked = (carrier.queued() >= limits.max_outbound_bytes)
                .then_some(crate::conn::DataBlock::Egress);
            let mut vacant = match {
                let requests: &mut Records<stream::Key, I, 9> = requests;
                requests.try_vacant(stream, ())
            } {
                Ok((vacant, ())) => vacant,
                Err(failure) => {
                    drop(chunk);
                    retire(
                        requests,
                        account,
                        carrier,
                        turn.owner,
                        stream,
                        turn.mode,
                        reject::raw::rejected(failure),
                    );
                    binding.discard();
                    let _ = entry.discard();
                    for left in quota {
                        *left += 1;
                    }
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
            drop(binding);
            drop(entry);
            control
        } else {
            let stream = selected.parts_mut().0.target().stream();
            let binding = table.entry(index, stream);
            let target = selected.into_parts().0.discard();
            for left in quota {
                *left += 1;
            }
            if let Some(binding) = binding {
                binding.discard();
                let blocked = (carrier.queued() >= limits.max_outbound_bytes)
                    .then_some(crate::conn::DataBlock::Egress);
                let mut vacant = match {
                    let requests: &mut Records<stream::Key, I, 9> = requests;
                    requests.try_vacant(target.stream(), ())
                } {
                    Ok((vacant, ())) => vacant,
                    Err(failure) => {
                        retire(
                            requests,
                            account,
                            carrier,
                            turn.owner,
                            stream,
                            turn.mode,
                            reject::raw::rejected(failure),
                        );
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

pub(in crate::server) unsafe fn release_request<
    'row,
    'value,
    'd,
    I,
    B,
    O,
    Owner: Copy,
    M,
    const LIVE: bool,
>(
    row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    value: credit::raw::Loan<slot::Occupied<'value, B>, O>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    owner: Owner,
    mode: &mut M,
) -> Result<(), credit::Error>
where
    B: body::Release,
    O: credit::Origin,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
{
    let call = identify(owner, row.key());
    let vacant = row.into_uninit();
    let result = value.release().try_abandon(ledger, &mut mode.body(call));
    drop(vacant);
    result
}

pub(in crate::server) fn retire<'d, I, C: Copy, F, M, const N: usize>(
    rows: &mut Runtime<stream::Key, I, crate::conn::DataBlock, N>,
    account: &mut credit::raw::Account,
    conn: &mut Connection<'d, F>,
    owner: C,
    key: stream::Key,
    mode: &mut M,
    code: numbers::ErrorCode,
) where
    I: Incoming<'d>,
    F: rules::Policy,
    M: life::Mode<C, stream::Key>,
{
    match rows.entry(key) {
        Some(entry) => unsafe {
            response::raw::entry::<_, _, _, _, N, true, false>(
                entry.into_inner(),
                account,
                conn,
                owner,
                key,
                mode,
                code,
            )
        },
        None => {
            response::raw::retire::<_, _, _, _, true, false>(conn, owner, key, mode, code);
        }
    }
}

pub(in crate::server) fn failure<'slot, 'reg, 'd, ID, T, M, P, Flat, Queue, const N: usize>(
    vacant: schedule::raw::Vacant<'slot, 'd, Flat, server::Target<'d, ID>, Queue>,
    binding: registry::Entry<'reg, T>,
    quota: [&mut u32; N],
    key: stream::Key,
    error: &crate::conn::Error,
    turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
) -> numbers::ErrorCode
where
    ID: Identity + 'd,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    Queue: schedule::raw::Placement<'slot, 'd, Source = server::Target<'d, ID>>,
{
    let code = error.code();
    respond(turn.mode, identify(turn.owner, key), error, turn.report);
    release::<ID, T, _, _, N>(vacant, binding, quota);
    code
}

pub(in crate::server) fn release<'slot, 'reg, 'd, ID, T, Flat, Queue, const N: usize>(
    vacant: schedule::raw::Vacant<'slot, 'd, Flat, server::Target<'d, ID>, Queue>,
    task: registry::Entry<'reg, T>,
    quota: [&mut u32; N],
) where
    ID: Identity + 'd,
    Queue: schedule::raw::Placement<'slot, 'd, Source = server::Target<'d, ID>>,
{
    task.discard();
    drop(vacant);
    for left in quota {
        *left += 1;
    }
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
