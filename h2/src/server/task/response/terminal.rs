use crate::{
    conn::{DataBlock, event},
    frame::numbers::ErrorCode,
    server::{
        Target,
        lane::Plan,
        response::encode,
        task::{
            Connection, WORK_LANES, identify,
            input::{reject, write},
            registry, response, run,
            works::{self, queued_flow},
        },
    },
};
use dope::core::driver::{route::Identity, schedule::app::step::Flow};
use dope::manifold::network::listener::conn;
use sark_core::{
    body::credit,
    http::{
        owner::cause,
        payload::response::dispatch::{self, route::PolicyOf},
    },
    life::{self, Mode as _},
    manifold::{
        schedule::ControlTurn,
        task::{
            Body, Head, Quota, Storage, StreamSlot,
            entry::{Detached, Record, Reuse, Vacant},
        },
    },
    request::Id,
};
use std::{convert::Infallible, mem::MaybeUninit, ops::ControlFlow, task::Poll};

pub trait Terminal<'d, Route, Reply, Flat: Storage, const METHOD: u8>
where
    Reply: dispatch::Emit<'d, 'd, Route, Infallible>,
{
    type Receipt<R>;

    fn place<V: Vacant<Value = Flat>>(
        vacant: V,
    ) -> impl StreamSlot<Reply::Stream, Owner = Option<Self::Receipt<V::Record>>>;

    fn record<R>(receipt: Self::Receipt<R>) -> R;

    fn complete<'row, ID, I, Task, R, const D: bool, X, const N: usize, Stage: super::Finish>(
        turn: &mut run::Turn<'_, '_, 'd, X>,
        carrier: &mut Connection<'d, X::Fields>,
        vacant: impl Vacant<Value = Flat, Record = R>,
        head: Head<impl Sized, Reply, Id<'d>>,
        binding: registry::Entry<'_, Task>,
        incoming: super::Row<'row, I, WORK_LANES, Stage>,
        quota: [&mut u32; N],
    ) -> ControlTurn<DataBlock>
    where
        'd: 'row,
        ID: Identity + 'd,
        I: run::Incoming<'d>,
        R: Record<D, Value = Flat, Target = Target<'d, ID>>,
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
        Route: PolicyOf,
    {
        const { assert!(N <= 1) };
        let owner = turn.owner;
        let key = incoming.key();
        let call = identify(owner, key);
        let mut place = MaybeUninit::uninit();
        let mut output = response::Output::empty(&mut place, incoming, life::Outcome::Completed);
        let code = 'unwritten: {
            let (writer, code) = 'unprepared: {
                let encoder = encode::Encoder::<X, _, Route, false, METHOD>::new(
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
                let (writer, progress, end) = if let Some(receipt) = receipt {
                    let mut record = Self::record::<R>(receipt);
                    if Stage::FRESH {
                        record.target().report.finish();
                    }
                    let source = (record.idle(), binding, Quota::new(quota));
                    let (writer, progress) = ready.commit();
                    (writer, progress, ControlFlow::Continue(source))
                } else {
                    let (writer, progress) = ready.commit();
                    if let Err(ref error) = progress {
                        drop(output);
                        break 'unprepared (writer, run::failure(turn, call, error));
                    }
                    run::release(binding, quota);
                    (
                        writer,
                        progress,
                        ControlFlow::Break(life::Outcome::Completed),
                    )
                };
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
                >(output, writer, progress, turn.exchange(call), end);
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
        batch: &mut run::Batch<'_, '_, '_, '_, 'd, I, O, X, impl Sized>,
        mut record: impl Detached<Value = Flat, Target = Target<'d, ID>>,
        outcome: Poll<(Reply, Id<'d>)>,
        requeue: bool,
        head_tag: HeadCase,
        quota: [&mut u32; N],
    ) -> (Flow, ControlTurn<DataBlock>)
    where
        ID: Identity + 'd,
        I: run::Reset<'d, O> + run::Marker<false>,
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
        Flat: From<Head<HeadCase, Reply, Id<'d>>>,
        Route: PolicyOf,
    {
        const {
            assert!(N <= 1);
        }
        let turn = &mut *batch.turn;
        let Poll::Ready((output, request)) = outcome else {
            return works::pending(record, requeue, batch.index, turn.owner, turn.mode);
        };
        let queue = record.owners();
        let stream = record.target().stream();
        let task_row = record.vacate();
        batch.sent = true;
        let Some(binding) = batch.table.entry(batch.index, stream) else {
            Quota::new(quota).release(task_row);
            drop(output);
            return (queued_flow(queue, turn.owner, false), ControlTurn::idle());
        };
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
        if turn.can_reply(batch.native) {
            let call = identify(turn.owner, stream);
            turn.mode.observe(life::Event::TaskPollReady(call));
            turn.reply_ready(stream);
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
            .insert(Flat::from(Head {
                tag: head_tag,
                completed: output,
                id: request,
            }))
            .idle();
        let incoming = vacant.insert(I::VALUE);
        let control = ControlTurn::blocked(DataBlock::Egress).apply(incoming);
        entry.target().report.finish();
        let call = identify(turn.owner, stream);
        turn.mode.observe(life::Event::TaskPollReady(call));
        turn.reply_ready(stream);
        drop(entry);
        (queued_flow(queue, turn.owner, false), control)
    }
}

impl<'d, Route, Reply, Flat, Case, S, const METHOD: u8> Terminal<'d, Route, Reply, Flat, METHOD>
    for Body<Case, S>
where
    Reply: dispatch::Emit<'d, 'd, Route, Infallible, Stream = S>,
    Case: Default,
    Flat: Storage + From<Self>,
{
    type Receipt<R> = R;

    fn place<V: Vacant<Value = Flat>>(
        vacant: V,
    ) -> impl StreamSlot<Reply::Stream, Owner = Option<Self::Receipt<V::Record>>> {
        Reuse(vacant, Case::default())
    }

    fn record<R>(receipt: R) -> R {
        receipt
    }
}

impl<'d, Route, Reply, Flat: Storage, const METHOD: u8> Terminal<'d, Route, Reply, Flat, METHOD>
    for ()
where
    Reply: dispatch::Emit<'d, 'd, Route, Infallible>,
{
    type Receipt<R> = (Infallible, Infallible);

    fn place<V: Vacant<Value = Flat>>(
        vacant: V,
    ) -> impl StreamSlot<Reply::Stream, Owner = Option<Self::Receipt<V::Record>>> {
        drop(vacant);
    }

    fn record<R>(receipt: Self::Receipt<R>) -> R {
        match receipt.0 {}
    }
}
