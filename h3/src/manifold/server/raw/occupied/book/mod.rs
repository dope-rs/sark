use crate::{
    frame::ErrorCode,
    manifold::{
        self, Phase,
        encoder::Pending,
        requests::{self, Error, exchange::Stop},
        server::{
            self, deadline::state, failure, rotation, session::finish, startup, task::ingress::head,
        },
    },
};
use dope_quic::{
    conn::{id, scope, stream::resident::Handle},
    stream::{Recv, release},
    wire::stream,
};
use o3::{
    alloc,
    buffer::{resident, segments, storage},
    depot::{
        self,
        arena::hash::runtime::{self, entry::Live},
        index::Initialized,
    },
    mem,
};
use sark_core::{
    body::credit,
    deadline::timeline::Transition,
    decode::incoming::Incoming as _,
    life::{self, Event, Outcome, audit::Snapshot, exchange},
    manifold::stream::Boundary,
};
use sark_http::field::metadata::{
    block,
    section::{
        self,
        state::{RetainedHead, Selected},
    },
};
use std::{pin::Pin, ptr};

mod entries;
pub(in crate::manifold::server::raw) use entries::{Payload, Queue, Reserved, Slot};

pub(in crate::manifold) struct Book<
    'd,
    A: server::raw::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    pub(in crate::manifold) entries: entries::Entries<'d, A, M, ID>,
    pub(in crate::manifold) body_credit: credit::raw::Account,
    pub(in crate::manifold::server::raw) request: credit::Limits,
    pub(in crate::manifold::server::raw) connection: credit::Limits,
    pub(in crate::manifold) segments: mem::raw::Owner<
        segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    >,
}

impl<'d, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8> Book<'d, A, M, ID> {
    pub(in crate::manifold) fn try_new(plan: &startup::Setup) -> Result<Self, alloc::Error> {
        let cap = plan.chunks.get();
        Ok(Self {
            entries: entries::Entries::try_new(plan.requests)?,
            body_credit: credit::raw::Account::new(),
            request: plan.request,
            connection: plan.connection,
            segments: segments::raw::Header::try_new(segments::Plan {
                segments: cap,
                chains: cap / 2,
            })?,
        })
    }

    pub(in crate::manifold) fn begin<'scope, O, L, D, B>(
        &mut self,
        owner: Option<requests::Identity>,
        index: Option<u32>,
        boundary: Boundary,
        head: RetainedHead<<A::Plan as section::Policy>::Block, Selected<A::Plan>, block::Plan>,
        app: &A,
        rotation: &mut L,
        native: &mut head::Head<'_, 'scope, 'd, A, O, D, B, ID>,
    ) where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        L: rotation::State<'d>,
        D: state::State<'d>,
        B: Recv,
    {
        let Some(live) = self
            .entries
            .resolve(owner, index, boundary == Boundary::End)
        else {
            return failure::unbound(native.life, native.conn, owner, index);
        };
        let id = live.id();
        let mut reserved = match live.entry.get().entry.phase() {
            Phase::Reserved => server::raw::Reserved { entry: live },
            Phase::Stopped => {
                if boundary == Boundary::End {
                    if let Err(error) =
                        D::transition(native.deadline, id, Transition::InputFinished, native.now)
                    {
                        return native.close(error.code());
                    }
                    live.remove();
                    if let Err(error) = finish::removed(
                        native.h3,
                        native.deadline,
                        native.now,
                        native.conn,
                        id,
                        false,
                    ) {
                        native.close(error.code());
                    }
                }
                return;
            }
            _ => return native.close(ErrorCode::Internal),
        };
        if let Err(rotation::Admission::Draining { .. }) = rotation.admit(id.stream_id()) {
            return reserved
                .entry
                .reject_input(ErrorCode::RequestRejected, native);
        }
        reserved.entry.entry.get_mut().method = head.control().method();
        let segments = self.segments.get();
        self.body_credit.scope(|mut ledger| {
            let (root, input) = reserved.input(&ledger);
            A::h3_begin(
                app,
                head,
                root,
                input,
                &mut ledger,
                segments,
                native,
                self.request.bytes,
                boundary,
            );
        });
    }

    /// Consumes every entry and its credit and queue roots before certifying closure.
    pub(in crate::manifold) fn drain_owned<C: Copy, O>(
        self,
        app: Pin<&mut A>,
        life: &mut O,
        handle: C,
    ) -> Snapshot
    where
        O: life::Mode<C, stream::Id, Retention = M>,
    {
        let Self {
            entries,
            body_credit: mut credit,
            ..
        } = self;
        let residual = credit.scope(|mut ledger| entries.drain(&mut ledger, app, life, handle));
        let held = credit.retained();
        Snapshot::default().request(
            residual.entries,
            held.bytes(),
            held.chunks().into_raw() as usize,
            residual.ready,
        )
    }

    pub(in crate::manifold) fn retire<'scope, O, D, B>(
        &mut self,
        id: requests::Id,
        mut app: Pin<&mut A>,
        outcome: Outcome,
        native: &mut head::Head<'_, 'scope, 'd, A, O, D, B, ID>,
    ) where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use crate::manifold::server::raw::Entry;
        let mut selected = match self.entries.entry(id) {
            Ok(selected) => selected,
            Err(error) => return native.close(error.code()),
        };
        let flow = exchange::Id::new(native.handle, id.stream_id());
        'released: {
            let live = unsafe {
                depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((
                    &selected.entry,
                    selected.entry.slot_index(),
                ))
            };
            let slot = Live::project_raw(live);
            let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
            match unsafe { &mut *place } {
                Entry::Active(task) => {
                    selected.idle();
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { server::raw::stop(place) };
                    A::cancel(app.as_mut(), task);
                    native.life.observe(Event::TaskCancelled(flow));
                }
                Entry::Streaming(task) => {
                    selected.idle();
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { server::raw::stop(place) };
                    A::cancel(app.as_mut(), task);
                }
                Entry::Initial(initial, task) => {
                    selected.idle();
                    let task = unsafe { ptr::from_mut(task).read() };
                    let initial = unsafe { server::raw::take_slot(place, initial) };
                    A::cancel(app.as_mut(), task);
                    Pending::discard(initial, native.h3.h3_mut(), id);
                }
                Entry::Chunk(chunk, task) => {
                    selected.idle();
                    let task = unsafe { ptr::from_mut(task).read() };
                    let chunk = unsafe { server::raw::take_slot(place, chunk) };
                    A::cancel(app.as_mut(), task);
                    drop(chunk);
                }
                Entry::Response(initial) | Entry::Closing(initial) => {
                    selected.idle();
                    let initial = unsafe { server::raw::take_slot(place, initial) };
                    Pending::discard(initial, native.h3.h3_mut(), id);
                }
                Entry::Finishing => {
                    selected.idle();
                    unsafe { server::raw::stop(place) };
                }
                Entry::Incoming(input) => {
                    let proof = native.life.body(flow);
                    let released = self.body_credit.scope(|mut ledger| {
                        let loan = unsafe { ledger.bind_mut(input) };
                        unsafe { server::raw::stop(place) };
                        let loan = unsafe { loan.into_slot() };
                        match <A::Incoming>::release(loan) {
                            Some(release) => {
                                let result = release.try_abandon(&mut ledger, proof);
                                selected.remove();
                                result.map_err(Error::from)
                            }
                            None => {
                                selected.remove();
                                drop(proof);
                                Ok(())
                            }
                        }
                    });
                    if let Err(error) = released {
                        return native.close(error.code());
                    }
                    break 'released;
                }
                entry @ (Entry::Reserved | Entry::Responding(_) | Entry::Duplex(_)) => {
                    let proof = native.life.body(flow);
                    *entry = Entry::Stopped;
                    selected.remove();
                    drop(proof);
                    break 'released;
                }
                Entry::Stopped => {
                    let proof = native.life.body(flow);
                    selected.remove();
                    drop(proof);
                    if let Err(error) = finish::removed(
                        native.h3,
                        native.deadline,
                        native.now,
                        native.conn,
                        id,
                        false,
                    ) {
                        native.close(error.code());
                    }
                    return;
                }
            }

            selected.entry.discard();
        }
        let retired = finish::removed(
            native.h3,
            native.deadline,
            native.now,
            native.conn,
            id,
            false,
        );
        flow.retire(native.life, outcome);
        if let Err(error) = retired {
            native.close(error.code());
        }
    }

    pub(in crate::manifold) fn stop<'scope, O, B, const SEND_STOP: bool>(
        &mut self,
        id: requests::Id,
        h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
        mut app: Pin<&mut A>,
        life: &mut O,
        conn: &mut scope::Access<'scope, 'd, ID, B>,
        resident: Handle<'scope>,
        flow: exchange::Id<id::Handle<id::Driver<'d>, ID>, stream::Id>,
    ) -> Result<Stop, Error>
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>,
        B: Recv,
    {
        use crate::manifold::server::raw::Entry;
        self.body_credit.scope(|mut ledger| {
            let proof = life.body(flow);
            let mut selected = self.entries.entry(id)?;
            let live = unsafe {
                depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((
                    &selected.entry,
                    selected.entry.slot_index(),
                ))
            };
            let slot = Live::project_raw(live);
            let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
            let finished;
            match unsafe { &mut *place } {
                Entry::Active(task) => {
                    drop(proof);
                    if SEND_STOP {
                        server::raw::stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { server::raw::stop(place) };
                    A::cancel(app.as_mut(), task);
                    life.observe(Event::TaskCancelled(flow));
                }
                Entry::Streaming(task) => {
                    drop(proof);
                    if SEND_STOP {
                        server::raw::stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { server::raw::stop(place) };
                    A::cancel(app.as_mut(), task);
                }
                Entry::Initial(initial, task) => {
                    drop(proof);
                    if SEND_STOP {
                        server::raw::stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    let initial = unsafe { server::raw::take_slot(place, initial) };
                    A::cancel(app.as_mut(), task);
                    Pending::discard(initial, h3.h3_mut(), id);
                }
                Entry::Chunk(chunk, task) => {
                    drop(proof);
                    if SEND_STOP {
                        server::raw::stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    let chunk = unsafe { server::raw::take_slot(place, chunk) };
                    A::cancel(app.as_mut(), task);
                    drop(chunk);
                }
                Entry::Response(initial) | Entry::Closing(initial) => {
                    drop(proof);
                    if SEND_STOP {
                        server::raw::stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let initial = unsafe { server::raw::take_slot(place, initial) };
                    Pending::discard(initial, h3.h3_mut(), id);
                }
                Entry::Finishing => {
                    drop(proof);
                    if SEND_STOP {
                        server::raw::stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    unsafe { server::raw::stop(place) };
                }
                Entry::Stopped => {
                    drop(selected);
                    drop(proof);
                    if SEND_STOP {
                        server::raw::stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(Stop::Ignored);
                }
                entry @ (Entry::Reserved | Entry::Responding(_)) => {
                    *entry = Entry::Stopped;
                    selected.stop();
                    drop(proof);
                    if SEND_STOP {
                        server::raw::stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(Stop::Exchange(0));
                }
                Entry::Duplex(state) => {
                    let state = unsafe { server::raw::withdraw(place, state) };
                    let bytes = state.input.into_buffer().discard();
                    selected.stop();
                    drop(proof);
                    if SEND_STOP {
                        server::raw::stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(Stop::Exchange(bytes));
                }
                Entry::Incoming(input) => {
                    let loan = unsafe { ledger.bind_mut(input) };
                    unsafe { server::raw::stop(place) };
                    let loan = unsafe { loan.into_slot() };
                    match <A::Incoming>::release(loan) {
                        Some(release) => {
                            let result = release.try_abandon(&mut ledger, proof);
                            selected.stop();
                            result.map_err(Error::from)?;
                        }
                        None => {
                            selected.stop();
                            drop(proof);
                        }
                    }
                    if SEND_STOP {
                        server::raw::stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(Stop::Exchange(0));
                }
            }
            if finished {
                selected.entry.discard();
            }
            Ok(Stop::Task)
        })
    }
}
