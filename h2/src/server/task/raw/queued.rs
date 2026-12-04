use std::{convert::Infallible, mem, pin::Pin, task::Poll};

use dope::{
    core::{
        driver::{
            Local,
            route::Identity,
            schedule::{
                app::{self, step::Flow},
                ready::task::owner,
            },
        },
        executor::task::{
            Fiber,
            context::Context,
            storage::{
                Scope,
                fixed::{
                    self,
                    schedule::{self, ready::owned, result},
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
    mem::{Lease, lease},
};
use sark_core::{
    body::credit,
    deadline::timeline::Transition,
    life::{self, exchange},
    manifold::{
        schedule::{ControlTurn, DataTurn, Records, Runtime, WorkClass},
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
            self, identify, input::reject, registry, response, timers::Transitions,
            works::{self, queued_flow},
        },
    },
    stream,
};

pub unsafe trait Queued<'d, ID: Identity + 'd, R: task::raw::Worker<'d, ID>>:
    Storage<'d> + task::raw::BodyResume<'d, ID>
{
    fn poll<'plane, 'call, 'turn, M, P, F>(
        selected: Lease<
            schedule::raw::Record<
                'plane,
                'd,
                Self,
                server::Target<'d, ID>,
                owned::Dequeued<'plane, 'd, server::Target<'d, ID>>,
            >,
            lease::Open,
        >,
        cx: Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        quotas: &mut Self::Quotas,
        requests: &mut Runtime<stream::Key, R::Incoming, DataBlock, 9>,
        account: &mut credit::raw::Account,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, R::Task>,
        limits: &server::Config,
        carrier: &mut task::Connection<'d, F>,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        sent: &mut bool,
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

    fn poll_head<'plane, 'call, 'turn, M, P>(
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        selected: Lease<
            schedule::raw::Record<
                'plane,
                'd,
                Self,
                server::Target<'d, ID>,
                owned::Dequeued<'plane, 'd, server::Target<'d, ID>>,
            >,
            lease::Open,
        >,
        mut context: Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        index: &direct::Table<stream::Key, R::Task>,
    ) -> (Flow, ControlTurn<DataBlock>)
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        'd: 'call,
        'turn: 'call,
    {
        let admitted = context.admitted(permit);
        drop(admitted);
        let requeue = context.take_requeue();
        drop(context);
        works::pending(selected, requeue, index, turn.owner, turn.mode)
    }

    unsafe fn poll_fixed<
        'plane,
        'call,
        'turn,
        M,
        P,
        F,
        Route,
        V,
        Case: Copy,
        Tag: Copy,
        const N: usize,
    >(
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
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
        fixed: Tag,
        sent: &mut bool,
        requests: &mut Runtime<stream::Key, R::Incoming, DataBlock, 9>,
        account: &mut credit::raw::Account,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, R::Task>,
        carrier: &mut task::Connection<'d, F>,
        limits: &server::Config,
    ) -> (Flow, ControlTurn<DataBlock>)
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
        'd: 'call,
        'turn: 'call,
        Case: schedule::raw::Variant<Self, Value = schedule::raw::Future<Case, V, Id<'d>>>,
        V: Fiber<'d>,
        V::Output: dispatch::Response<'d, 'd, Route, Infallible, Stream = dispatch::Never>,
    {
        const {
            assert!(N <= 1);
            assert!(mem::size_of::<R::Incoming>() >= mem::size_of::<Fixed<'d, Tag, V::Output>>());
            assert!(mem::align_of::<R::Incoming>() >= mem::align_of::<Fixed<'d, Tag, V::Output>>());
        }
        let (request, output) = {
            let mut value = selected.parts_mut().0.value();
            let request = value.as_ref().get_ref().id;
            // SAFETY: this typed product owns the same pinned Future field.
            let future = unsafe { value.as_mut().map_unchecked_mut(|value| &mut value.future) };
            let (output, _) = unsafe { context.admitted(permit).invoke(future) };
            (request, output)
        };
        let requeue = context.take_requeue();
        drop(context);
        let output = match output {
            Poll::Pending => {
                return works::pending(
                    selected, requeue, index, turn.owner, turn.mode,
                );
            }
            Poll::Ready(output) => output,
        };
        let queue = selected.parts_mut().0.owners();
        let stream = selected.parts_mut().0.target().stream();
        let binding = table.entry(index, stream);
        let target = selected.into_parts().0.discard();
        for left in quota {
            *left += 1;
        }
        *sent = true;
        let Some(binding) = binding else {
            drop(output);
            return (queued_flow(queue, turn.owner, false), ControlTurn::idle());
        };
        binding.discard();

        let call = identify(turn.owner, target.stream());
        turn.mode.observe(life::Event::TaskPollReady(call));
        let blocked = (carrier.queued() >= limits.max_outbound_bytes).then_some(DataBlock::Egress);
        let mut vacant = match {
            let requests: &mut Records<stream::Key, R::Incoming, 9> = requests;
            requests.try_vacant(stream, ())
        } {
            Ok((vacant, ())) => vacant,
            Err(failure) => {
                drop(output);
                task::raw::retire(
                    requests,
                    account,
                    carrier,
                    turn.owner,
                    stream,
                    turn.mode,
                    reject::raw::rejected(failure),
                );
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
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        mut tasks: Pin<
            &mut Scope<
                'brand,
                schedule::Pool<'d, Self, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
            >,
        >,
        quotas: &mut Self::Quotas,
        requests: &mut task::raw::Requests<R::Incoming, 9>,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        driver: &mut Local<'d>,
        carrier: &mut task::Connection<'d, F>,
        limits: &server::Config,
    ) -> (Progress, bool)
    where
        R: task::raw::Worker<'d, ID, Task = fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
    {
        use result::Selection;

        let mut progress = Progress::default();
        let mut sent = false;
        loop {
            let flow = {
                let mut scope = tasks.as_mut().scope();
                let item = match scope.as_mut().select(
                    owner::Scope::Exact(owner::Owner::from(turn.owner)),
                    turn.work,
                ) {
                    Selection::Idle => break,
                    Selection::Yielded => {
                        progress.exhaust();
                        break;
                    }
                    Selection::Ready(item) => item,
                };
                let (selected, context, permit) = item.into_parts(driver);
                let (flow, turn) = Self::poll(
                    selected,
                    context,
                    permit,
                    quotas,
                    &mut requests.requests,
                    &mut requests.body_credit,
                    table,
                    index,
                    limits,
                    carrier,
                    turn,
                    &mut sent,
                );
                requests.requests.account(turn);
                flow
            };
            progress.record();
            if matches!(flow, Flow::Yield) {
                break;
            }
        }
        (progress, sent)
    }

    unsafe fn write<'brand, 'row, M, P, F>(
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        row: entry::raw::Slot<'row, stream::Key, R::Incoming, 9, true>,
        carrier: &mut task::Connection<'d, F>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
        mut scope: Pin<
            &mut Scope<
                'brand,
                schedule::Pool<'d, Self, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
            >,
        >,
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
            drop(row.into_uninit());
            reject::raw::close::<_, _, _, _, true>(
                carrier,
                identify(turn.owner, key),
                numbers::ErrorCode::InternalError,
                turn.mode,
            );
            return ControlTurn::idle();
        };
        let mut entries = scope.as_mut().scope();
        let entry: schedule::raw::Record<
            '_,
            'd,
            Self,
            server::Target<'d, ID>,
            schedule::raw::Attached<'_, 'd, server::Target<'d, ID>>,
        > = unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((
                entries.as_mut(),
                binding.task().position(),
            ))
        }
        .into();
        unsafe { Self::consume_head(entry, binding, row, quotas, carrier, turn) }
    }
}
