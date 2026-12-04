use crate::{
    conn::{DataBlock, event},
    server::{
        self,
        app::Response,
        response::encode,
        task::{
            self, Connection, identify, registry, response,
            input::{finish, reject, start, write},
            timers::Transitions,
            works::{self, queued_flow},
        },
    },
    stream,
};
use dope::core::{
    driver::{
        route::Identity,
        schedule::app::{self, step::Flow},
    },
    executor::task::{
        Fiber,
        context::Context,
        storage::fixed::{self, schedule, schedule::ready::owned},
    },
};
use dope::manifold::network::listener::conn;
use o3::{
    base::num::Epoch,
    depot::{arena::slab::external, map::direct, queue::indexed::lanes::entry},
    mem::{Lease, lease},
};
use sark_core::{
    body::credit,
    deadline::timeline::Transition,
    life::{self, exchange},
    manifold::{
        schedule::{ControlTurn, DataTurn, Records, Runtime, WorkClass},
        task::{Body, Head},
    },
};
use sark_http::{
    field::metadata::section::rules, owner::cause, payload::response::dispatch, request::Id,
};
use std::{convert::Infallible, ops::ControlFlow, task::Poll};

pub trait Terminal<'d, Route, Reply, Flat>
where
    Reply: dispatch::Response<'d, 'd, Route, Infallible>,
{
    /// # Safety
    /// All three entries name the same selected task and request; headers are idle.
    unsafe fn complete<
        'slot,
        'reg,
        'row,
        ID,
        I,
        Task,
        Queue,
        M,
        P,
        F,
        const N: usize,
        const LIVE: bool,
    >(
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        carrier: &mut Connection<'d, F>,
        vacant: schedule::raw::Vacant<'slot, 'd, Flat, server::Target<'d, ID>, Queue>,
        id: Id<'d>,
        complete: Reply,
        binding: registry::Entry<'reg, Task>,
        incoming: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        quota: [&mut u32; N],
    ) -> ControlTurn<DataBlock>
    where
        'd: 'row,
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        Queue: schedule::raw::Placement<'slot, 'd, Source = server::Target<'d, ID>>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy;

    unsafe fn poll_stream<
        'plane,
        'call,
        'turn,
        ID,
        I,
        M,
        P,
        F,
        V,
        Case: Copy,
        HeadCase: Copy,
        NativeTag: Copy,
        const N: usize,
    >(
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        mut selected: Lease<
            schedule::raw::Record<
                'plane,
                'd,
                Flat,
                server::Target<'d, ID>,
                owned::Dequeued<'plane, 'd, server::Target<'d, ID>>,
                Case,
            >,
            lease::Open,
        >,
        mut context: Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        head_tag: HeadCase,
        task_tag: NativeTag,
        quota: [&mut u32; N],
        sent: &mut bool,
        requests: &mut Runtime<stream::Key, I, DataBlock, 9>,
        account: &mut credit::raw::Account,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'_, 'd, ID, external::Key<Epoch>>>,
        carrier: &mut Connection<'d, F>,
        limits: &server::Config,
    ) -> (Flow, ControlTurn<DataBlock>)
    where
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
        'd: 'call,
        'turn: 'call,
        Case: schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, V, Id<'d>>>,
        V: Fiber<'d, Output = Reply>,
        HeadCase:
            schedule::raw::Variant<Flat, Value = Head<HeadCase, Reply, Id<'d>>>,
    {
        const {
            assert!(N <= 1);
        }
        let (request, output) = {
            let mut value = selected.parts_mut().0.value();
            let request = value.as_ref().get_ref().id;
            // SAFETY: this typed product owns the same pinned Future field.
            let future = unsafe { value.as_mut().map_unchecked_mut(|value| &mut value.future) };
            let (output, _) = unsafe { context.admitted(permit).invoke(future) };
            (request, output)
        };
        let output = match output {
            Poll::Pending => {
                let requeue = context.take_requeue();
                drop(context);
                return works::pending(selected, requeue, index, turn.owner, turn.mode);
            }
            Poll::Ready(output) => output,
        };
        let queue = selected.parts_mut().0.owners();
        let stream = selected.parts_mut().0.target().stream();
        // SAFETY: The final vacancy retains the pinned storage while Future ends before Context.
        let task_row = unsafe { selected.into_parts().0.clear() };
        let _ = context.take_requeue();
        drop(context);
        *sent = true;
        let Some(binding) = table.entry(index, stream) else {
            drop(start::raw::park(task_row, head_tag, output, request));
            return (queued_flow(queue, turn.owner, false), ControlTurn::idle());
        };
        let blocked = (carrier.queued() >= limits.max_outbound_bytes
            || !carrier.streams().headers().is_ready())
        .then_some(DataBlock::Egress);
        let mut vacant = match {
            let requests: &mut Records<stream::Key, I, 9> = requests;
            requests.try_vacant(stream, ())
        } {
            Ok((vacant, ())) => vacant,
            Err(failure) => {
                task::raw::retire(
                    requests,
                    account,
                    carrier,
                    turn.owner,
                    stream,
                    turn.mode,
                    reject::raw::rejected(failure),
                );
                binding.discard();
                let _ = start::raw::park(task_row, head_tag, output, request).discard();
                for left in quota {
                    *left += 1;
                }
                let call = identify(turn.owner, stream);
                turn.mode.observe(life::Event::TaskCancelled(call));
                call.retire(turn.mode, life::Outcome::Rejected);
                return (Flow::Yield, ControlTurn::idle());
            }
        };
        if blocked.is_none() {
            let call = identify(turn.owner, stream);
            turn.mode.observe(life::Event::TaskPollReady(call));
            if let Some(observer) = turn.mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::ResponseReady);
            }
            // SAFETY: Head and registry loan belong to this same completed task and output row.
            let control = unsafe {
                Self::complete(
                    turn, carrier, task_row, request, output, binding, vacant, quota,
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
        let control = ControlTurn::from_step(
            blocked.map_or(DataTurn::Progress(WorkClass::Control), DataTurn::Blocked),
            WorkClass::Control,
        )
        .apply(incoming);
        entry.target().reported();
        let call = identify(turn.owner, stream);
        turn.mode.observe(life::Event::TaskPollReady(call));
        if let Some(observer) = turn.mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        drop(binding);
        drop(entry);
        (queued_flow(queue, turn.owner, false), control)
    }
}

impl<'d, Route, Reply, Flat, Case, S> Terminal<'d, Route, Reply, Flat>
    for Body<Case, S>
where
    Reply: dispatch::Response<'d, 'd, Route, Infallible, Stream = S>,
    Case: Copy + Default + schedule::raw::Variant<Flat, Value = Self>,
{
    unsafe fn complete<
        'slot,
        'reg,
        'row,
        ID,
        I,
        Task,
        Queue,
        M,
        P,
        F,
        const N: usize,
        const LIVE: bool,
    >(
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        carrier: &mut Connection<'d, F>,
        mut vacant: schedule::raw::Vacant<'slot, 'd, Flat, server::Target<'d, ID>, Queue>,
        id: Id<'d>,
        complete: Reply,
        binding: registry::Entry<'reg, Task>,
        incoming: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        quota: [&mut u32; N],
    ) -> ControlTurn<DataBlock>
    where
        'd: 'row,
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        Queue: schedule::raw::Placement<'slot, 'd, Source = server::Target<'d, ID>>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
    {
        const {
            assert!(N <= 1);
        }
        let owner = turn.owner;
        let key = incoming.key();
        let call = identify(owner, key);
        let mut output = unsafe { response::raw::Output::empty(incoming, life::Outcome::Completed) };
        let error = 'unwritten: {
            let prepared;
            {
                let encoder = unsafe {
                    encode::raw::Encoder::<_, M, _, conn::Id<'d, ID>, true>::new(
                        (&mut *carrier, key),
                        output.head(),
                        Some(id),
                        (
                            schedule::raw::Vacant::borrow::<Case>(&mut vacant),
                            Case::default(),
                            true,
                        ),
                    )
                };
                match <Reply as dispatch::Response<'d, 'd, Route, Infallible>>::consume(
                    complete, encoder,
                ) {
                    Ok(parts) => prepared = parts,
                    Err(error) => break 'unwritten error,
                }
            }
            let (writer, error) = 'unprepared: {
                let ready;
                let source;
                {
                    let prepared = prepared;
                    match prepared {
                        Ok(parts) => (ready, source) = parts,
                        Err(error) => break 'unprepared error,
                    }
                }
                'no_stream: {
                    {
                        let source = source;
                        match source {
                            Some(source) => drop(source.into_uninit()),
                            None => break 'no_stream,
                        }
                    }
                    let mut source = unsafe { vacant.assume_init::<Case>() };
                    if !LIVE {
                        source.target().reported();
                    }
                    let source = source.idle();
                    let (writer, progress) = ready.commit();
                    let progress = progress.map(|step| step.map_break(|_| DataBlock::Egress));
                    return unsafe {
                        write::raw::head::<_, _, _, _, _, _, _, 9, LIVE, false, true, true>(
                            output,
                            writer,
                            progress,
                            owner,
                            ControlFlow::Continue((source, binding, quota)),
                            turn.mode,
                            turn.report,
                        )
                    };
                }
                return unsafe { finish::raw::complete(output, ready, vacant, binding, quota, turn) };
            };
            drop(output);
            let code = task::raw::failure(vacant, binding, quota, key, &error, turn);
            if let Some(retired) = writer.reset::<event::Retirement>(code) {
                retired.release(turn.mode, owner, cause::Staging::Reset);
            }
            call.retire(turn.mode, life::Outcome::Rejected);
            return ControlTurn::idle();
        };
        drop(output);
        let code = task::raw::failure(vacant, binding, quota, key, &error, turn);
        if let Some(retired) = carrier.streams().retire(key, code) {
            retired.release(turn.mode, owner, cause::Staging::Reset);
        }
        call.retire(turn.mode, life::Outcome::Rejected);
        ControlTurn::idle()
    }
}

impl<'d, Route, Reply, Flat> Terminal<'d, Route, Reply, Flat> for ()
where
    Reply: dispatch::Response<'d, 'd, Route, Infallible>,
{
    unsafe fn complete<
        'slot,
        'reg,
        'row,
        ID,
        I,
        Task,
        Queue,
        M,
        P,
        F,
        const N: usize,
        const LIVE: bool,
    >(
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        carrier: &mut Connection<'d, F>,
        vacant: schedule::raw::Vacant<'slot, 'd, Flat, server::Target<'d, ID>, Queue>,
        id: Id<'d>,
        complete: Reply,
        binding: registry::Entry<'reg, Task>,
        incoming: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        quota: [&mut u32; N],
    ) -> ControlTurn<DataBlock>
    where
        'd: 'row,
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        Queue: schedule::raw::Placement<'slot, 'd, Source = server::Target<'d, ID>>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
    {
        const {
            assert!(N <= 1);
        }
        let owner = turn.owner;
        let key = incoming.key();
        let call = identify(owner, key);
        let mut output = unsafe { response::raw::Output::empty(incoming, life::Outcome::Completed) };
        let encoder = unsafe {
            encode::raw::Encoder::<_, M, (), conn::Id<'d, ID>, true>::new(
                (&mut *carrier, key),
                output.head(),
                Some(id),
                (),
            )
        };
        let prepared = match <Reply as dispatch::Response<'d, 'd, Route, Infallible>>::consume(
            complete, encoder,
        ) {
            Ok(parts) => parts,
            Err(error) => {
                drop(output);
                let code = task::raw::failure(vacant, binding, quota, key, &error, turn);
                if let Some(retired) = carrier.streams().retire(key, code) {
                    retired.release(turn.mode, owner, cause::Staging::Reset);
                }
                call.retire(turn.mode, life::Outcome::Rejected);
                return ControlTurn::idle();
            }
        };
        match prepared {
            Ok((ready, _)) => unsafe {
                finish::raw::complete(output, ready, vacant, binding, quota, turn)
            },
            Err((writer, error)) => {
                drop(output);
                let code = task::raw::failure(vacant, binding, quota, key, &error, turn);
                if let Some(retired) = writer.reset::<event::Retirement>(code) {
                    retired.release(turn.mode, owner, cause::Staging::Reset);
                }
                call.retire(turn.mode, life::Outcome::Rejected);
                ControlTurn::idle()
            }
        }
    }
}
