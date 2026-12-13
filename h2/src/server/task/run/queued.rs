use std::{convert::Infallible, fmt::Debug, pin::Pin, task::Poll};

use dope::{
    core::driver::{Local, route::Identity, schedule::app::step::Flow},
    manifold::network::listener::conn,
};
use o3::{depot::map::keyed::exact, mem::quota::Admission};
use sark_core::{
    body::credit,
    http::payload::response::dispatch::{self, route::PolicyOf},
    life::{
        self, Mode as _,
        session::report::{self, Report as _},
    },
    manifold::{
        schedule::{ControlTurn, DataTurn, WorkClass},
        server::drain::Progress,
        task::{Head, Quota, Storage, entry, exec::Chunked, response::State},
    },
    request::Id,
};

use crate::{
    conn::DataBlock,
    frame::numbers,
    server::{
        Selected, Target,
        lane::Plan,
        response::{Pending, retire},
        task::{
            Connection, WORK_LANES, identify,
            input::reject,
            registry, response,
            run::{Incoming as _, Marker},
            works::{self, queued_flow},
        },
    },
};

pub trait Queued<'d, ID: Identity + 'd, R: super::Worker<'d, ID>>: Storage {
    type Tasks;

    fn poll<O: credit::Origin, X>(
        tasks: Pin<&mut Self::Tasks>,
        driver: &mut Local<'d>,
        quotas: &mut Self::Quotas,
        batch: &mut super::Batch<'_, '_, '_, '_, 'd, R::Incoming<O>, O, X, R::Task>,
    ) -> Admission<(Flow, ControlTurn<DataBlock>)>
    where
        X: Plan<'d, Conn = conn::Id<'d, ID>>;

    fn consume_head<'reg, 'row, O: credit::Origin, X>(
        entry: impl entry::Attached<Value = Self, Target = Target<'d, ID>>,
        binding: registry::Entry<'reg, R::Task>,
        row: Selected<'row, R::Incoming<O>, WORK_LANES>,
        quotas: &mut Self::Quotas,
        carrier: &mut Connection<'d, X::Fields>,
        turn: &mut super::Turn<'_, '_, 'd, X>,
    ) -> ControlTurn<DataBlock>
    where
        'd: 'row,
        X: Plan<'d, Conn = conn::Id<'d, ID>>;

    fn poll_head<O: credit::Origin, X>(
        batch: &mut super::Batch<'_, '_, '_, '_, 'd, R::Incoming<O>, O, X, R::Task>,
        record: impl entry::Detached<Value = Self, Target = Target<'d, ID>>,
        requeue: bool,
    ) -> (Flow, ControlTurn<DataBlock>)
    where
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
    {
        works::pending(
            record,
            requeue,
            batch.index,
            batch.turn.owner,
            batch.turn.mode,
        )
    }

    fn poll_fixed<O: credit::Origin, X, Route, Reply, Case, const N: usize>(
        batch: &mut super::Batch<'_, '_, '_, '_, 'd, R::Incoming<O>, O, X, R::Task>,
        record: impl entry::Detached<Value = Self, Target = Target<'d, ID>>,
        outcome: Poll<(Reply, Id<'d>)>,
        requeue: bool,
        quota: [&mut u32; N],
        tag: Case,
    ) -> (Flow, ControlTurn<DataBlock>)
    where
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
        R::Incoming<O>: From<Head<Case, Reply, Id<'d>>>,
        Route: PolicyOf,
        Reply: dispatch::Emit<'d, 'd, Route, Infallible, Stream = dispatch::Never>,
    {
        let Poll::Ready((output, request)) = outcome else {
            return Self::poll_head(batch, record, requeue);
        };
        let turn = &mut *batch.turn;
        let carrier = &mut *batch.native;
        let book = &mut *batch.book;
        let table = &mut *batch.table;
        let index = &mut *batch.index;
        let queue = record.owners();
        let stream = Quota::new(quota).discard(record).stream();
        let binding = table.entry(index, stream);
        batch.sent = true;
        let Some(binding) = binding else {
            drop(output);
            return (queued_flow(queue, turn.owner, false), ControlTurn::idle());
        };
        binding.discard();

        let call = identify(turn.owner, stream);
        turn.mode.observe(life::Event::TaskPollReady(call));
        let vacant = match book.requests.try_vacant(stream) {
            Ok(vacant) => vacant,
            Err(_) => {
                drop(output);
                book.retire(carrier, stream, turn, numbers::ErrorCode::InternalError);
                call.retire(turn.mode, life::Outcome::Rejected);
                return (Flow::Yield, ControlTurn::idle());
            }
        };
        if turn.can_reply(carrier) {
            turn.reply_ready(stream);
            let control = response::Output::complete::<ID, X, Route, Reply>(
                vacant,
                request,
                output,
                carrier.egress(),
                turn,
            );
            return (queued_flow(queue, turn.owner, false), control);
        }
        let incoming = vacant.insert(R::Incoming::<O>::from(Head {
            tag,
            id: request,
            completed: output,
        }));
        let control = ControlTurn::blocked(DataBlock::Egress).apply(incoming);
        turn.reply_ready(stream);
        (queued_flow(queue, turn.owner, false), control)
    }

    fn poll_body<O: credit::Origin, X, E: Debug, const N: usize>(
        batch: &mut super::Batch<'_, '_, '_, '_, 'd, R::Incoming<O>, O, X, R::Task>,
        mut record: impl entry::Detached<Value = Self, Target = Target<'d, ID>>,
        outcome: Chunked<'d, E>,
        requeue: bool,
        quota: [&mut u32; N],
    ) -> (Flow, ControlTurn<DataBlock>)
    where
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
        R::Incoming<O>: Marker<true>,
    {
        let book = &mut *batch.book;
        let carrier = &mut *batch.native;
        let turn = &mut *batch.turn;
        let table = &mut *batch.table;
        let index = &mut *batch.index;
        let quota = Quota::new(quota);
        let (queue, control) = match outcome {
            Chunked::Held | Chunked::Pending => return Self::poll_head(batch, record, requeue),
            Chunked::Item(item) => {
                let queue = record.owners();
                batch.sent = true;
                let stream = record.target().stream();
                let Some(binding) = table.entry(index, stream) else {
                    drop(item);
                    quota.discard(record);
                    return (queued_flow(queue, turn.owner, false), ControlTurn::idle());
                };
                let (chunk, boundary) = match item {
                    Ok(chunk) => chunk,
                    Err(error) => {
                        let call = identify(turn.owner, stream);
                        if X::Mode::ENABLED {
                            turn.mode.diagnostic(&error);
                        } else {
                            turn.report.external(report::Scope::Exchange(call), &error);
                        }
                        drop(error);
                        retire::<_, _, true, false>(
                            carrier.egress(),
                            turn.owner,
                            stream,
                            turn.mode,
                            numbers::ErrorCode::InternalError,
                        );
                        binding.discard();
                        quota.discard(record);
                        call.retire(turn.mode, life::Outcome::Rejected);
                        return (Flow::Yield, ControlTurn::idle());
                    }
                };
                let blocked = (carrier.protocol().queued() >= turn.limits.max_outbound_bytes)
                    .then_some(DataBlock::Egress);
                let vacant = match book.requests.try_vacant(stream) {
                    Ok(vacant) => vacant,
                    Err(_) => {
                        drop(chunk);
                        book.retire(carrier, stream, turn, numbers::ErrorCode::InternalError);
                        binding.discard();
                        quota.discard(record);
                        identify(turn.owner, stream).retire(turn.mode, life::Outcome::Rejected);
                        return (Flow::Yield, ControlTurn::idle());
                    }
                };
                let pending = Pending::chunk(chunk, boundary);
                let acquired = if X::Mode::ENABLED {
                    pending.retention()
                } else {
                    Default::default()
                };
                let incoming = vacant.insert(R::Incoming::<O>::body(pending, State::Streaming));
                let control = ControlTurn::from_step(
                    blocked.map_or(DataTurn::Progress(WorkClass::Data), DataTurn::Blocked),
                    WorkClass::Data,
                )
                .apply(incoming);
                if !acquired.is_empty() {
                    turn.mode.staging(identify(turn.owner, stream), acquired);
                }
                record.idle();
                (queue, control)
            }
            Chunked::Done => {
                let queue = record.owners();
                let stream = quota.discard(record).stream();
                batch.sent = true;
                let control = if let Some(binding) = table.entry(index, stream) {
                    binding.discard();
                    let blocked = (carrier.protocol().queued() >= turn.limits.max_outbound_bytes)
                        .then_some(DataBlock::Egress);
                    let vacant = match book.requests.try_vacant(stream) {
                        Ok(vacant) => vacant,
                        Err(_) => {
                            book.retire(carrier, stream, turn, numbers::ErrorCode::InternalError);
                            identify(turn.owner, stream).retire(turn.mode, life::Outcome::Rejected);
                            return (Flow::Yield, ControlTurn::idle());
                        }
                    };
                    let incoming = vacant.insert(R::Incoming::<O>::VALUE);
                    ControlTurn::from_step(
                        blocked.map_or(DataTurn::Progress(WorkClass::Control), DataTurn::Blocked),
                        WorkClass::Control,
                    )
                    .apply(incoming)
                } else {
                    ControlTurn::idle()
                };
                (queue, control)
            }
        };
        (queued_flow(queue, turn.owner, false), control)
    }

    fn drive<O: credit::Origin, X>(
        batch: &mut super::Batch<'_, '_, '_, '_, 'd, R::Incoming<O>, O, X, R::Task>,
        mut tasks: Pin<&mut Self::Tasks>,
        quotas: &mut Self::Quotas,
        driver: &mut Local<'d>,
    ) -> (Progress, bool)
    where
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
    {
        let mut progress = Progress::default();
        loop {
            let (flow, control) = match Self::poll(tasks.as_mut(), driver, quotas, batch) {
                Admission::Empty => break,
                Admission::Exhausted => {
                    progress.exhaust();
                    break;
                }
                Admission::Item(result) => result,
            };
            batch.book.requests.account(control);
            progress.record();
            if matches!(flow, Flow::Yield) {
                break;
            }
        }
        (progress, batch.sent)
    }

    fn write<'row, O: credit::Origin, X>(
        turn: &mut super::Turn<'_, '_, 'd, X>,
        row: Selected<'row, R::Incoming<O>, WORK_LANES>,
        carrier: &mut Connection<'d, X::Fields>,
        tasks: &mut registry::Table,
        index: &mut exact::Table<crate::Key, R::Task>,
        mut entries: impl entry::Scope<'d, Value = Self, Target = Target<'d, ID>, Task = R::Task>,
        quotas: &mut Self::Quotas,
    ) -> ControlTurn<DataBlock>
    where
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
        'd: 'row,
    {
        if !carrier.protocol().is_idle() {
            return ControlTurn::blocked(DataBlock::Egress).apply(row);
        }
        let key = row.key();
        if let Some(binding) = tasks.entry(index, key) {
            if let Some(entry) = entries.entry(binding.task()) {
                return Self::consume_head::<O, X>(entry, binding, row, quotas, carrier, turn);
            }
            binding.discard();
        }
        row.retire();
        reject::close::<_, _, true>(
            carrier.egress(),
            identify(turn.owner, key),
            numbers::ErrorCode::InternalError,
            turn.mode,
        );
        ControlTurn::idle()
    }
}
