use std::{convert::Infallible, mem, pin::Pin, task::Poll};

use dope::{
    core::{
        driver::{
            Local,
            route::Identity,
            schedule::{app::step::Flow, ready::task::owner},
        },
        executor::task::{
            Fiber,
            storage::{
                Scope,
                fixed::{
                    self,
                    schedule::{self, result},
                },
            },
        },
    },
    manifold::network::listener::conn,
};
use o3::{
    base::num::Epoch,
    depot::{
        self, arena::slab::external, index::Initialized, map::direct, queue::indexed::lanes::entry,
    },
};
use sark_core::{
    deadline::timeline::Transition,
    life::{self, exchange},
    manifold::{
        schedule::{ControlTurn, DataTurn, WorkClass},
        server::drain::Progress,
        task::{Fixed, Storage},
    },
};
use sark_http::{field::metadata::section::rules, payload::response::dispatch, request::Id};

use crate::{
    conn::DataBlock,
    frame::numbers,
    server::{
        self,
        app::Response,
        task::{
            self, identify,
            input::reject,
            registry, response,
            timers::Transitions,
            works::{self, queued_flow},
        },
    },
    stream,
};

pub struct Batch<'a, 'meta, 'work, 'd, I, ID: Identity + 'd, F: rules::Policy, M, P, T> {
    pub book: &'a mut super::Requests<I, 9>,
    pub native: &'a mut task::Connection<'d, F>,
    pub turn: &'a mut super::Turn<'meta, 'work, 'd, conn::Id<'d, ID>, M, P>,
    pub table: &'a mut registry::Table,
    pub index: &'a mut direct::Table<stream::Key, T>,
    pub sent: bool,
}

/// # Safety
/// Each dequeued variant must use its matching generated task, request layout and quota.
pub unsafe trait Queued<'d, ID: Identity + 'd, R: task::raw::Worker<'d, ID>>:
    Storage<'d> + task::raw::BodyResume<'d, ID>
{
    fn poll<'plane, 'call, 'turn, M, P, F>(
        item: super::Ready<'plane, 'turn, 'd, Self, ID>,
        driver: &'call mut Local<'d>,
        quotas: &mut Self::Quotas,
        batch: &mut Batch<'_, '_, '_, 'd, R::Incoming, ID, F, M, P, R::Task>,
    ) -> (Flow, ControlTurn<DataBlock>)
    where
        'd: 'call,
        'turn: 'call,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy;

    /// # Safety
    /// Entry and row name the same published Head. The exclusive native
    /// connection retains its idle-header admission through consumption.
    unsafe fn consume_head<'slot, 'reg, 'row, M, P, F>(
        entry: schedule::raw::Record<
            'slot,
            'd,
            Self,
            server::Target<'d, ID>,
            schedule::raw::Attached<'slot, 'd, server::Target<'d, ID>>,
        >,
        binding: registry::Entry<'reg, R::Task>,
        row: entry::raw::Slot<'row, stream::Key, R::Incoming, 9, true>,
        quotas: &mut Self::Quotas,
        carrier: &mut task::Connection<'d, F>,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> ControlTurn<DataBlock>
    where
        'd: 'row,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy;

    fn poll_head<'plane, 'call, 'turn, M, P, F>(
        batch: &mut Batch<'_, '_, '_, 'd, R::Incoming, ID, F, M, P, R::Task>,
        item: super::Ready<'plane, 'turn, 'd, Self, ID>,
        driver: &'call mut Local<'d>,
    ) -> (Flow, ControlTurn<DataBlock>)
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
        'd: 'call,
        'turn: 'call,
    {
        let (selected, context, _) = item.into_parts(driver);
        works::pending(
            selected,
            context.into_requeue(),
            batch.index,
            batch.turn.owner,
            batch.turn.mode,
        )
    }

    /// # Safety
    /// The selected case owns this future and its fixed tag identifies its output in the request row.
    unsafe fn poll_fixed<'plane, 'call, 'turn, M, P, F, Route, V, Case, Tag: Copy, const N: usize>(
        batch: &mut Batch<'_, '_, '_, 'd, R::Incoming, ID, F, M, P, R::Task>,
        item: super::Ready<'plane, 'turn, 'd, Self, ID, Case>,
        driver: &'call mut Local<'d>,
        quota: [&mut u32; N],
        fixed: Tag,
    ) -> (Flow, ControlTurn<DataBlock>)
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
        'd: 'call,
        'turn: 'call,
        Case: Copy + schedule::raw::Variant<Self, Value = schedule::raw::Future<Case, V, Id<'d>>>,
        V: Fiber<'d>,
        V::Output: dispatch::Emit<'d, 'd, Route, Infallible, Stream = dispatch::Never>,
    {
        const {
            assert!(N <= 1);
            assert!(mem::size_of::<R::Incoming>() >= mem::size_of::<Fixed<'d, Tag, V::Output>>());
            assert!(mem::align_of::<R::Incoming>() >= mem::align_of::<Fixed<'d, Tag, V::Output>>());
        }
        let (mut selected, mut context, permit) = item.into_parts(driver);
        let turn = &mut *batch.turn;
        let carrier = &mut *batch.native;
        let book = &mut *batch.book;
        let table = &mut *batch.table;
        let index = &mut *batch.index;
        let (request, output) = {
            let value = selected.parts_mut().0.value();
            let request = value.as_ref().get_ref().id;
            let (output, _) = unsafe { context.admitted(permit).invoke(value.fiber()) };
            (request, output)
        };
        let requeue = context.into_requeue();
        let output = match output {
            Poll::Pending => {
                return works::pending(selected, requeue, index, turn.owner, turn.mode);
            }
            Poll::Ready(output) => output,
        };
        let queue = selected.parts_mut().0.owners();
        let stream = sark_core::manifold::task::Quota::new(quota)
            .discard(selected.into_parts().0)
            .stream();
        let binding = table.entry(index, stream);
        batch.sent = true;
        let Some(binding) = binding else {
            drop(output);
            return (queued_flow(queue, turn.owner, false), ControlTurn::idle());
        };
        binding.discard();

        let call = identify(turn.owner, stream);
        turn.mode.observe(life::Event::TaskPollReady(call));
        let blocked =
            (carrier.queued() >= turn.limits.max_outbound_bytes).then_some(DataBlock::Egress);
        let mut vacant = match book.requests.try_vacant(stream) {
            Ok(vacant) => vacant,
            Err(failure) => {
                drop(output);
                book.retire(carrier, stream, turn, reject::raw::rejected(failure));
                call.retire(turn.mode, life::Outcome::Rejected);
                return (Flow::Yield, ControlTurn::idle());
            }
        };
        if blocked.is_none() && carrier.streams().headers().is_ready() {
            if let Some(observer) = turn.mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::ResponseReady);
            }
            let control = unsafe {
                response::raw::Output::<'_, 'd, R::Incoming, 9, false, true, false>::complete::<
                    ID,
                    F,
                    M,
                    P,
                    Route,
                    V::Output,
                >(vacant, request, output, carrier, turn)
            };
            return (queued_flow(queue, turn.owner, false), control);
        }
        let pointer = vacant.as_mut_ptr().cast::<Fixed<'d, Tag, V::Output>>();
        unsafe {
            pointer.as_ptr().write(Fixed {
                tag: fixed,
                id: request,
                output,
            })
        };
        let incoming = unsafe { vacant.assume_init() };
        let control = match blocked {
            Some(blocked) => ControlTurn::from_step(DataTurn::Blocked(blocked), WorkClass::Control),
            None => ControlTurn::blocked(DataBlock::Egress),
        }
        .apply(incoming);
        if let Some(observer) = turn.mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        (queued_flow(queue, turn.owner, false), control)
    }

    fn drive<'brand, M, P, F>(
        batch: &mut Batch<'_, '_, '_, 'd, R::Incoming, ID, F, M, P, R::Task>,
        mut tasks: Pin<&mut Scope<'brand, super::Pool<'d, Self, ID>>>,
        quotas: &mut Self::Quotas,
        driver: &mut Local<'d>,
    ) -> (Progress, bool)
    where
        R: task::raw::Worker<'d, ID, Task = fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
    {
        use result::Selection;

        let mut progress = Progress::default();
        loop {
            let flow = {
                let mut scope = tasks.as_mut().reborrow();
                let item = match scope.as_mut().select(
                    owner::Scope::Exact(owner::Owner::from(batch.turn.owner)),
                    batch.turn.work,
                ) {
                    Selection::Idle => break,
                    Selection::Yielded => {
                        progress.exhaust();
                        break;
                    }
                    Selection::Ready(item) => item,
                };
                let (flow, control) = Self::poll(item, driver, quotas, batch);
                batch.book.requests.account(control);
                flow
            };
            progress.record();
            if matches!(flow, Flow::Yield) {
                break;
            }
        }
        (progress, batch.sent)
    }

    /// # Safety
    /// The header row and task binding must belong to this scope and original quota.
    unsafe fn write<'brand, 'row, M, P, F>(
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        row: entry::raw::Slot<'row, stream::Key, R::Incoming, 9, true>,
        carrier: &mut task::Connection<'d, F>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        mut scope: Pin<&mut Scope<'brand, super::Pool<'d, Self, ID>>>,
        quotas: &mut Self::Quotas,
    ) -> ControlTurn<DataBlock>
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
        R: task::raw::Worker<'d, ID, Task = fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        'd: 'row,
    {
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(DataBlock::Egress).apply(row);
        }
        let key = row.key();
        let Some(binding) = tasks.entry(index, key) else {
            row.into_uninit();
            reject::raw::close::<_, _, _, _, true>(
                carrier,
                identify(turn.owner, key),
                numbers::ErrorCode::InternalError,
                turn.mode,
            );
            return ControlTurn::idle();
        };
        let mut entries = scope.as_mut().reborrow();
        let entry: schedule::raw::Record<
            '_,
            'd,
            Self,
            server::Target<'d, ID>,
            schedule::raw::Attached<'_, 'd, server::Target<'d, ID>>,
        > = unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((entries.as_mut(), binding.task()))
        }
        .into();
        unsafe { Self::consume_head(entry, binding, row, quotas, carrier, turn) }
    }
}
