use crate::{
    conn::{DataBlock, event},
    frame::numbers::ErrorCode,
    server::{
        Target,
        lane::Plan,
        response::encode,
        task::{
            Connection, Dequeued, WORK_LANES, identify,
            input::{finish, reject, write},
            registry,
            response::{self, Installed},
            run,
            works::{self, queued_flow},
        },
    },
};
use dope::core::driver::{route::Identity, schedule::app::step::Flow};
use dope::manifold::network::listener::conn;
use dope_fiber::task::{context::Requeue, storage::fixed, storage::fixed::schedule::entry};
use o3::{base::num::Epoch, depot::arena::slab::external};
use sark_core::{
    body::credit,
    deadline::{control::Transitions, timeline::Transition},
    life::{self, Mode as _},
    manifold::{
        schedule::ControlTurn,
        task::{Body, Head, Quota, Storage, response::StreamSlot},
    },
};
use sark_http::{
    owner::cause,
    payload::response::dispatch::{self, route::PolicyOf},
    request::Id,
};
use std::{convert::Infallible, ops::ControlFlow, task::Poll};

type Vacant<'s, 'd, F, ID, const D: bool> =
    entry::Vacant<'s, 'd, F, Target<'d, ID>, Target<'d, ID>, D>;

pub trait Terminal<'d, Route, Reply, Flat, const METHOD: u8>
where
    Reply: dispatch::Emit<'d, 'd, Route, Infallible>,
{
    fn place<ID: Identity + 'd, const D: bool>(
        vacant: Vacant<'_, 'd, Flat, ID, D>,
    ) -> impl StreamSlot<Reply::Stream, Owner = Option<impl Installed<'d, ID>>>;

    fn complete<'reg, 'row, ID, I, Task, const D: bool, X, const N: usize, Stage: super::Finish>(
        turn: &mut run::Turn<'_, '_, 'd, X>,
        carrier: &mut Connection<'d, X::Fields>,
        vacant: Vacant<'_, 'd, Flat, ID, D>,
        head: Head<impl Copy, Reply, Id<'d>>,
        binding: registry::Entry<'reg, Task>,
        incoming: super::Row<'row, I, WORK_LANES, Stage>,
        quota: [&mut u32; N],
    ) -> ControlTurn<DataBlock>
    where
        'd: 'row,
        ID: Identity + 'd,
        I: run::Incoming<'d>,
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
        Route: PolicyOf,
    {
        const { assert!(N <= 1) };
        let owner = turn.owner;
        let key = incoming.key();
        let call = identify(owner, key);
        let mut output = response::Output::empty(incoming, life::Outcome::Completed);
        let code = 'unwritten: {
            let (writer, code) = 'unprepared: {
                let encoder = encode::Encoder::<_, X::Mode, _, X::Conn, Route, false, METHOD>::new(
                    (carrier.egress(), key),
                    output.head(),
                    Some(head.id),
                    Self::place(vacant),
                    turn.clock,
                    turn.now.into(),
                );
                let (ready, receipt) = match Reply::consume(head.completed, encoder) {
                    Ok(Ok(parts)) => parts,
                    Ok(Err((writer, ref error))) => {
                        drop(output);
                        break 'unprepared (writer, run::failure(turn, call, error));
                    }
                    Err(ref error) => {
                        drop(output);
                        break 'unwritten run::failure(turn, call, error);
                    }
                };
                let Some(receipt) = receipt else {
                    return finish::complete::<ID, _, _, _, N, Stage>(
                        output, ready, binding, quota, turn,
                    );
                };
                let source = receipt.held::<_, N, Stage>(binding, quota);
                let (writer, progress) = ready.commit();
                return write::head::<
                    _,
                    event::Retirement,
                    _,
                    _,
                    _,
                    _,
                    WORK_LANES,
                    Stage,
                    false,
                    true,
                >(
                    output,
                    writer,
                    progress,
                    turn.exchange(call),
                    ControlFlow::Continue(source),
                );
            };
            run::release(binding, quota);
            if let Some(retired) = writer.reset::<event::Retirement>(code) {
                retired.release(turn.mode, owner, cause::Staging::Reset);
            }
            call.retire(turn.mode, life::Outcome::Rejected);
            return ControlTurn::idle();
        };
        run::release(binding, quota);
        reject::close::<_, _, true>(carrier.egress(), call, code, turn.mode);
        ControlTurn::idle()
    }

    fn poll_stream<ID, I, O: credit::Origin, X, HeadCase, const N: usize>(
        batch: &mut run::Batch<
            '_,
            '_,
            '_,
            '_,
            'd,
            I,
            O,
            X,
            fixed::Id<'_, 'd, ID, external::Key<Epoch>>,
        >,
        state: Dequeued<'_, 'd, Flat, Target<'d, ID>>,
        outcome: Poll<(Reply, Id<'d>)>,
        requeue: Requeue,
        head_tag: HeadCase,
        quota: [&mut u32; N],
    ) -> (Flow, ControlTurn<DataBlock>)
    where
        ID: Identity + 'd,
        I: run::Reset<'d, O> + run::Marker<false>,
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
        HeadCase: entry::Variant<Flat, Value = Head<HeadCase, Reply, Id<'d>>>,
        Route: PolicyOf,
    {
        const {
            assert!(N <= 1);
        }
        let turn = &mut *batch.turn;
        let Poll::Ready((output, request)) = outcome else {
            return works::pending(state, requeue, batch.index, turn.owner, turn.mode);
        };
        let mut record = state.into_parts().0;
        let queue = record.owners();
        let stream = record.target().stream();
        let task_row = record.vacate();
        batch.sent = true;
        let Some(binding) = batch.table.entry(batch.index, stream) else {
            Quota::new(quota).release(task_row);
            drop(output);
            return (queued_flow(queue, turn.owner, false), ControlTurn::idle());
        };
        let blocked = batch.native.protocol().queued() >= turn.limits.max_outbound_bytes
            || !batch.native.protocol().is_idle();
        let vacant = match batch.book.requests.try_vacant(stream) {
            Ok(vacant) => vacant,
            Err(_) => {
                batch
                    .book
                    .retire(batch.native, stream, turn, ErrorCode::InternalError);
                binding.discard();
                drop(task_row);
                drop(output);
                Quota::new(quota).refund();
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
            let control = Self::complete(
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
            );
            return (queued_flow(queue, turn.owner, false), control);
        }
        let mut entry = task_row
            .insert::<HeadCase>(Head {
                tag: head_tag,
                completed: output,
                id: request,
            })
            .idle();
        let incoming = vacant.insert(I::VALUE);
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
    Case: Copy + Default + entry::Variant<Flat, Value = Self>,
    Flat: Storage<'d>,
{
    fn place<ID: Identity + 'd, const D: bool>(
        vacant: Vacant<'_, 'd, Flat, ID, D>,
    ) -> impl StreamSlot<Reply::Stream, Owner = Option<impl Installed<'d, ID>>> {
        (vacant, Case::default(), true)
    }
}

impl<'d, Route, Reply, Flat, const METHOD: u8> Terminal<'d, Route, Reply, Flat, METHOD> for ()
where
    Reply: dispatch::Emit<'d, 'd, Route, Infallible>,
{
    fn place<ID: Identity + 'd, const D: bool>(
        vacant: Vacant<'_, 'd, Flat, ID, D>,
    ) -> impl StreamSlot<Reply::Stream, Owner = Option<impl Installed<'d, ID>>> {
        drop(vacant);
    }
}
