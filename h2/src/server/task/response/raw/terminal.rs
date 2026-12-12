use crate::{
    conn::{DataBlock, event},
    server::{
        Target,
        lane::Plan,
        response::encode,
        task::{
            self, Connection, identify,
            input::{finish, reject, start, write},
            registry, response,
            works::{self, queued_flow},
        },
    },
    stream,
};
use dope::core::{
    driver::{Local, route::Identity, schedule::app::step::Flow},
    executor::task::{
        Fiber,
        storage::fixed::{self, schedule},
    },
};
use dope::manifold::network::listener::conn;
use o3::{
    base::num::Epoch,
    depot::{arena::slab::external, queue::indexed::lanes::entry},
    mem::slot,
};
use sark_core::{
    deadline::{control::Transitions, timeline::Transition},
    life::{self, Mode as _},
    manifold::{
        schedule::ControlTurn,
        task::{Body, Head, Quota, response::StreamSlot},
    },
};
use sark_http::{
    owner::cause,
    payload::response::dispatch::{self, route::PolicyOf},
    request::Id,
};
use std::{convert::Infallible, ops::ControlFlow, task::Poll};

pub trait Terminal<'d, Route, Reply, Flat, const METHOD: u8>
where
    Reply: dispatch::Emit<'d, 'd, Route, Infallible>,
{
    type Case: schedule::raw::Variant<Flat>;
    type Receipt;
    fn place(
        vacant: slot::Vacant<'_, <Self::Case as schedule::raw::Variant<Flat>>::Value>,
    ) -> impl StreamSlot<Reply::Stream, Owner = Option<impl Into<Self::Receipt>>>;

    /// # Safety
    /// The receipt comes from placing the reply in this vacancy of the selected task.
    unsafe fn held<'slot, ID, Task, Q, const N: usize, Stage: entry::raw::Phase>(
        receipt: Self::Receipt,
        vacant: schedule::raw::Vacant<'slot, 'd, Flat, Target<'d, ID>, Q>,
        binding: registry::Entry<'_, Task>,
        quota: [&mut u32; N],
    ) -> impl super::End<'d, conn::Id<'d, ID>>
    where
        ID: Identity + 'd,
        Q: schedule::raw::Placement<'slot, 'd, Source = Target<'d, ID>>;
    /// # Safety
    /// All three entries name the same selected task and request; headers are idle.
    /// A specified METHOD belongs to the admitted request for this stream.
    unsafe fn complete<
        'slot,
        'reg,
        'row,
        ID,
        I,
        Task,
        Queue,
        X,
        const N: usize,
        Stage: entry::raw::Phase,
    >(
        turn: &mut task::raw::Turn<'_, '_, 'd, X>,
        carrier: &mut Connection<'d, X::Fields>,
        mut vacant: schedule::raw::Vacant<'slot, 'd, Flat, Target<'d, ID>, Queue>,
        head: Head<impl Copy, Reply, Id<'d>>,
        binding: registry::Entry<'reg, Task>,
        incoming: entry::raw::Slot<'row, stream::Key, I, 9, Stage>,
        quota: [&mut u32; N],
    ) -> ControlTurn<DataBlock>
    where
        'd: 'row,
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        Queue: schedule::raw::Placement<'slot, 'd, Source = Target<'d, ID>>,
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
        Route: PolicyOf,
    {
        const { assert!(N <= 1) };
        let owner = turn.owner;
        let key = incoming.key();
        let call = identify(owner, key);
        let mut output =
            unsafe { response::raw::Output::empty(incoming, life::Outcome::Completed) };
        let code = 'unwritten: {
            let (writer, code) = 'unprepared: {
                let encoder = unsafe {
                    encode::raw::Encoder::<_, X::Mode, _, X::Conn, Route, true, false, METHOD>::new(
                        (carrier.egress(), key),
                        output.head(),
                        Some(head.id),
                        Self::place(vacant.borrow::<Self::Case>()),
                        turn.clock,
                        turn.now.into(),
                    )
                };
                let (ready, receipt) = match Reply::consume(head.completed, encoder) {
                    Ok(Ok((ready, owner))) => (ready, owner.map(Into::<Self::Receipt>::into)),
                    Ok(Err((writer, ref error))) => {
                        drop(output);
                        break 'unprepared (writer, task::raw::failure(turn, call, error));
                    }
                    Err(ref error) => {
                        drop(output);
                        break 'unwritten task::raw::failure(turn, call, error);
                    }
                };
                let Some(receipt) = receipt else {
                    return unsafe {
                        finish::raw::complete(output, ready, vacant, binding, quota, turn)
                    };
                };
                let source =
                    unsafe { Self::held::<_, _, _, N, Stage>(receipt, vacant, binding, quota) };
                let (writer, progress) = ready.commit();
                return unsafe {
                    write::raw::head::<_, event::Retirement, _, _, _, _, 9, Stage, false, true, true>(
                        output,
                        writer,
                        progress,
                        owner,
                        ControlFlow::Continue(source),
                        turn.mode,
                        turn.report,
                    )
                };
            };
            task::raw::release::<ID, _, _, _, N>(vacant, binding, quota);
            if let Some(retired) = writer.reset::<event::Retirement>(code) {
                retired.release(turn.mode, owner, cause::Staging::Reset);
            }
            call.retire(turn.mode, life::Outcome::Rejected);
            return ControlTurn::idle();
        };
        task::raw::release::<ID, _, _, _, N>(vacant, binding, quota);
        reject::raw::close::<_, _, true>(carrier.egress(), call, code, turn.mode);
        ControlTurn::idle()
    }

    /// # Safety
    /// The future, registry, quota and request store belong to the same worker and stream.
    /// The tags identify its head and request row. A specified METHOD matches the request.
    unsafe fn poll_stream<
        'plane,
        'call,
        'turn,
        ID,
        I,
        X,
        V,
        Case,
        HeadCase,
        NativeTag: Copy,
        const N: usize,
    >(
        batch: &mut task::raw::Batch<'_, '_, '_, 'd, I, X, fixed::Id<'_, 'd, ID, external::Key<Epoch>>>,
        item: schedule::raw::Item<'plane, 'turn, 'd, Flat, Target<'d, ID>, Target<'d, ID>, Case>,
        driver: &'call mut Local<'d>,
        head_tag: HeadCase,
        task_tag: NativeTag,
        quota: [&mut u32; N],
    ) -> (Flow, ControlTurn<DataBlock>)
    where
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
        'd: 'call,
        'turn: 'call,
        Case: Copy + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, V, Id<'d>>>,
        V: Fiber<'d, Output = Reply>,
        HeadCase: Copy + schedule::raw::Variant<Flat, Value = Head<HeadCase, Reply, Id<'d>>>,
        Route: PolicyOf,
    {
        const {
            assert!(N <= 1);
        }
        let (mut selected, mut context, permit) = item.into_parts(driver);
        let turn = &mut *batch.turn;
        let (request, output) = {
            let value = selected.parts_mut().0.value();
            let request = value.as_ref().get_ref().id;
            let (output, _) = unsafe { context.admitted(permit).invoke(value.fiber()) };
            (request, output)
        };
        let output = match output {
            Poll::Pending => {
                let requeue = context.into_requeue();
                return works::pending(selected, requeue, batch.index, turn.owner, turn.mode);
            }
            Poll::Ready(output) => output,
        };
        let queue = selected.parts_mut().0.owners();
        let stream = selected.parts_mut().0.target().stream();
        // SAFETY: The final vacancy retains the pinned storage while Future ends before Context.
        let task_row = unsafe { selected.into_parts().0.clear() };
        let _ = context.into_requeue();
        batch.sent = true;
        let Some(binding) = batch.table.entry(batch.index, stream) else {
            drop(start::raw::park(task_row, head_tag, output, request));
            return (queued_flow(queue, turn.owner, false), ControlTurn::idle());
        };
        let blocked = batch.native.protocol().queued() >= turn.limits.max_outbound_bytes
            || !batch.native.protocol().is_idle();
        let mut vacant = match batch.book.requests.try_vacant(stream) {
            Ok(vacant) => vacant,
            Err(failure) => {
                batch
                    .book
                    .retire(batch.native, stream, turn, reject::raw::rejected(failure));
                binding.discard();
                Quota::new(quota).discard(start::raw::park(task_row, head_tag, output, request));
                let call = identify(turn.owner, stream);
                turn.mode.observe(life::Event::TaskCancelled(call));
                call.retire(turn.mode, life::Outcome::Rejected);
                return (Flow::Yield, ControlTurn::idle());
            }
        };
        if !blocked {
            let call = identify(turn.owner, stream);
            turn.mode.observe(life::Event::TaskPollReady(call));
            if let Some(observer) = turn.mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::ResponseReady);
            }
            // SAFETY: Head and registry loan belong to this same completed task and output row.
            let control = unsafe {
                Self::complete(
                    turn,
                    batch.native,
                    task_row,
                    Head {
                        tag: (),
                        completed: output,
                        id: request,
                    },
                    binding,
                    vacant,
                    quota,
                )
            };
            return (queued_flow(queue, turn.owner, false), control);
        }
        let mut entry = start::raw::park(task_row, head_tag, output, request);
        unsafe {
            vacant
                .as_mut_ptr()
                .as_ptr()
                .cast::<NativeTag>()
                .write(task_tag);
        }
        let incoming = unsafe { vacant.assume_init() };
        let control = ControlTurn::blocked(DataBlock::Egress).apply(incoming);
        entry.target().report.finish();
        let call = identify(turn.owner, stream);
        turn.mode.observe(life::Event::TaskPollReady(call));
        if let Some(observer) = turn.mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        drop(entry);
        (queued_flow(queue, turn.owner, false), control)
    }
}

impl<'d, Route, Reply, Flat, Case, S, const METHOD: u8> Terminal<'d, Route, Reply, Flat, METHOD>
    for Body<Case, S>
where
    Reply: dispatch::Emit<'d, 'd, Route, Infallible, Stream = S>,
    Case: Copy + Default + schedule::raw::Variant<Flat, Value = Self>,
{
    type Case = Case;
    type Receipt = super::Installed;

    fn place(
        vacant: slot::Vacant<'_, Self>,
    ) -> impl StreamSlot<S, Owner = Option<impl Into<Self::Receipt>>> {
        (vacant, Case::default(), true)
    }

    unsafe fn held<'slot, ID, Task, Q, const N: usize, Stage: entry::raw::Phase>(
        _: Self::Receipt,
        vacant: schedule::raw::Vacant<'slot, 'd, Flat, Target<'d, ID>, Q>,
        binding: registry::Entry<'_, Task>,
        quota: [&mut u32; N],
    ) -> impl super::End<'d, conn::Id<'d, ID>>
    where
        ID: Identity + 'd,
        Q: schedule::raw::Placement<'slot, 'd, Source = Target<'d, ID>>,
    {
        let mut source = unsafe { vacant.assume_init::<Case>() };
        if !Stage::LIVE {
            source.target().report.finish();
        }
        (source.idle(), binding, Quota::new(quota))
    }
}

impl<'d, Route, Reply, Flat, const METHOD: u8> Terminal<'d, Route, Reply, Flat, METHOD> for ()
where
    Reply: dispatch::Emit<'d, 'd, Route, Infallible>,
{
    type Case = ();
    type Receipt = (Infallible, Infallible);

    fn place(
        vacant: slot::Vacant<'_, Flat>,
    ) -> impl StreamSlot<Reply::Stream, Owner = Option<impl Into<Self::Receipt>>> {
        (vacant, ())
    }

    unsafe fn held<'slot, ID, Task, Q, const N: usize, Stage: entry::raw::Phase>(
        receipt: Self::Receipt,
        _: schedule::raw::Vacant<'slot, 'd, Flat, Target<'d, ID>, Q>,
        _: registry::Entry<'_, Task>,
        _: [&mut u32; N],
    ) -> impl super::End<'d, conn::Id<'d, ID>>
    where
        ID: Identity + 'd,
        Q: schedule::raw::Placement<'slot, 'd, Source = Target<'d, ID>>,
    {
        receipt.0
    }
}
