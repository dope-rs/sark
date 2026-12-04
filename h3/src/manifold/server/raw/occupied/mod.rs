use crate::{
    conn::io::write::plan::Plan,
    frame::ErrorCode,
    manifold::{
        self,
        encoder::Pending,
        owners::Projection,
        requests::{self, Tag},
        server::{
            self,
            deadline::state,
            failure,
            session::{self, finish},
            task::ingress::head,
        },
    },
};
use dope::core::executor::task::storage::fixed::schedule;
use dope_quic::{
    conn::id,
    stream::{Recv, Retain, release},
    wire::stream,
};
use o3::{
    depot::{
        self,
        arena::hash::runtime::{self, entry::Live},
        index::Initialized,
        queue::links,
    },
    mem::slot,
};
use sark_core::{
    deadline::timeline::Transition,
    life::{self, Outcome, exchange},
    manifold::task::{
        self,
        response::{self, State::Complete},
    },
};
use sark_http::payload::response::{dispatch::chunk::Chunk, status::Code};
use std::{ops::ControlFlow, ptr};

mod book;
mod entry;
pub(in crate::manifold) use book::Book;
pub(super) use book::{Payload, Queue, Reserved, Slot};
pub(in crate::manifold) use entry::Entry;

pub struct Occupied<'a, 'd, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8> {
    pub(in crate::manifold) entry: Live<'a, Slot<'d, A, M, ID>, Tag>,
    pub(super) ready: &'a mut links::raw::Chain,
    pub(super) blocked: &'a mut links::raw::Chain,
}

impl<'a, 'd, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8>
    Occupied<'a, 'd, A, M, ID>
{
    pub(in crate::manifold) fn id(&self) -> requests::Id {
        use requests::Id;
        Id::from_entry(self.entry.get().identity, self.entry.key())
    }

    pub(super) fn idle(&mut self) {
        use crate::manifold::server::raw::Queue;
        let index = self.entry.slot_index();
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((&self.entry, index))
        };
        let slot = Live::project_raw(live);
        match unsafe { ptr::addr_of!((*slot).queue).read() } {
            Queue::Ready => {
                unsafe { depot::raw::Hooks::chain_unlink(&*self, self.ready, index) }.idle();
            }
            Queue::Blocked => {
                unsafe { depot::raw::Hooks::chain_unlink(&*self, self.blocked, index) }.idle();
            }
            Queue::Idle => return,
        }
        unsafe { ptr::addr_of_mut!((*slot).queue).write(Queue::Idle) };
    }

    pub(super) fn queue<const WAIT: bool, const ROTATE: bool>(&mut self) {
        use crate::manifold::server::raw::Queue;
        let next = if WAIT { Queue::Blocked } else { Queue::Ready };
        let index = self.entry.slot_index();
        let target = if WAIT { &*self.blocked } else { &*self.ready };
        let current = self.entry.get().queue;
        if current == next {
            if ROTATE {
                unsafe { target.rotate(&*self, index, &self.entry.get().ready, false) };
            }
            return;
        }
        unsafe {
            match current {
                Queue::Ready => {
                    let detached = depot::raw::Hooks::chain_unlink(&*self, self.ready, index);
                    depot::raw::Hooks::push(&*self, detached, target);
                }
                Queue::Blocked => {
                    let detached = depot::raw::Hooks::chain_unlink(&*self, self.blocked, index);
                    depot::raw::Hooks::push(&*self, detached, target);
                }
                Queue::Idle => depot::raw::Hooks::chain_push(&*self, target, index),
            }
        }
        self.entry.get_mut().queue = next;
    }

    pub(super) fn wake_if_idle(mut self) {
        use crate::manifold::server::raw::Queue;
        if self.entry.get().queue == Queue::Idle {
            self.queue::<false, false>();
        }
    }

    pub(super) fn remove(mut self) {
        self.idle();
        self.entry.discard();
    }

    pub(super) fn stop(mut self) {
        if self.entry.get().finished {
            self.remove();
        } else {
            self.idle();
        }
    }

    pub fn reserve(&mut self) {
        self.idle();
        self.entry.get_mut().entry = Entry::Reserved;
    }

    /// # Safety
    /// The entry owns vacant payload storage. A resident response already occupies its payload.
    pub(super) unsafe fn send_reply<'pending, const RESIDENT: bool, L, E, B>(
        mut self,
        tag: *mut u8,
        id: requests::Id,
        owner: slot::Occupied<'pending, Pending<'d, M>>,
        closing: bool,
        native: &mut head::Head<'_, '_, 'd, A, L, E, B, ID>,
    ) -> ControlFlow<()>
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        E: state::State<'d>,
        B: Recv,
    {
        let outcome = match native.send(owner, id) {
            Ok(ControlFlow::Break(owner)) => {
                unsafe {
                    Entry::hold::<RESIDENT, _>(tag, owner);
                    tag.cast::<Entry>().write(if closing {
                        Entry::Closing(())
                    } else {
                        Entry::Response(())
                    });
                }
                self.queue::<true, false>();
                return native.flow();
            }
            Ok(ControlFlow::Continue(Complete(outcome))) => Ok(outcome),
            Ok(ControlFlow::Continue(response::State::Streaming)) => Err(ErrorCode::Internal),
            Err(code) => Err(code),
        };
        self.finish(native, id, closing, outcome, None)
    }

    /// # Safety
    /// The root owns the pending payload storage and entry owns the initialized body.
    /// A resident response already occupies the root payload.
    pub(super) unsafe fn stream<'plane, const RESIDENT: bool, T, S, L, D, B, const N: usize>(
        mut self,
        root: *mut server::raw::Entry<
            A::Incoming,
            Code,
            server::raw::Duplex<'d, A::Duplex>,
            A::Task,
            Pending<'d, M>,
            Plan<Chunk<'d>>,
        >,
        id: requests::Id,
        owner: slot::Occupied<'_, Pending<'d, M>>,
        task: A::Task,
        mut entry: schedule::raw::Record<
            'plane,
            'd,
            A::Queued,
            server::Handle<'d, ID>,
            schedule::raw::Attached<'plane, 'd, server::Handle<'d, ID>>,
            T,
        >,
        quota: [&mut u32; N],
        native: &mut head::Head<'_, '_, 'd, A, L, D, B, ID>,
    ) -> ControlFlow<()>
    where
        T: schedule::raw::Variant<A::Queued, Value = task::Body<T, S>>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let outcome = match native.send(owner, id) {
            Ok(ControlFlow::Break(owner)) => {
                unsafe { Entry::hold_stream::<RESIDENT, _, _>(root.cast(), owner, task) };
                drop(entry);
                self.queue::<true, false>();
                return native.flow();
            }
            Ok(ControlFlow::Continue(response::State::Streaming)) => {
                entry.value().clear_held();
                unsafe { root.write(Entry::Streaming(task)) };
                entry.wake();
                self.idle();
                return native.flow();
            }
            Ok(ControlFlow::Continue(Complete(outcome))) => Ok(outcome),
            Err(code) => Err(code),
        };
        task::Storage::discard(entry, quota);
        drop(task);
        self.finish(native, id, false, outcome, None)
    }

    /// # Safety
    /// The tag identifies this request's entry and is covered by the same payload loan as send_reply.
    pub(super) unsafe fn publish<const RESIDENT: bool, L, D, B>(
        self,
        tag: *mut u8,
        id: requests::Id,
        reply: slot::Occupied<'_, Pending<'d, M>>,
        closing: bool,
        native: &mut head::Head<'_, '_, 'd, A, L, D, B, ID>,
    ) -> ControlFlow<()>
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let cancel =
            native
                .h3
                .ingress()
                .cancelled(native.conn, id.stream_id(), native.life, native.handle);
        if !matches!(cancel, Ok(false)) {
            Pending::discard(reply, native.h3.h3_mut(), id);
            return self.finish(native, id, closing, Ok(Outcome::Cancelled), cancel.err());
        }
        unsafe { self.send_reply::<RESIDENT, _, _, _>(tag, id, reply, closing, native) }
    }

    pub fn status<'scope, L, D, B>(
        self,
        code: Code,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let id = self.id();
        let mut selected = self;
        selected.entry.get_mut().entry = Entry::Responding(code);
        selected.queue::<false, false>();
        if let Err(error) =
            D::transition(native.deadline, id, Transition::ResponseReady, native.now)
        {
            native.close(error.code());
        }
    }

    pub fn guarded<'scope, L, D, B>(
        mut self,
        reply: slot::Occupied<'_, Pending<'d, M>>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let id = self.id();
        if let Err(error) =
            D::transition(native.deadline, id, Transition::ResponseReady, native.now)
        {
            let code = error.code();
            native.h3.h3_mut().reply().discard(id.target());
            drop(reply);
            self.reserve();
            return native.close(code);
        }
        let tag = ptr::from_mut(&mut self.entry.get_mut().entry).cast();
        let _ = unsafe { self.publish::<false, _, _, _>(tag, id, reply, true, native) };
    }

    pub fn reject_input<'scope, L, D, B>(
        mut self,
        code: ErrorCode,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let id = self.id();
        let Some(resident) = native.reject_input(id, code) else {
            return;
        };
        let proof = native
            .life
            .body(exchange::Id::new(native.handle, id.stream_id()));
        self.entry.get_mut().entry = Entry::Stopped;
        self.remove();
        drop(proof);
        native.rejected(id, resident, code);
    }

    pub fn reject<'scope, L, D, B>(
        self,
        error: task::Error<A::Admission>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let id = self.id();
        let retained = !self.entry.get().finished;
        self.stop();
        use crate::manifold::owners::Projection;
        use sark_core::route::Reject;

        let code = match A::rejection(&error) {
            Reject::Unavailable | Reject::PayloadTooLarge => ErrorCode::ExcessiveLoad,
            Reject::BadRequest => ErrorCode::Message,
            Reject::Internal => ErrorCode::Internal,
        };
        Projection::new(native.life, native.handle).reset(native.conn, id.target(), code);
        native.retired(id, retained);
    }

    pub(super) fn end_body<'scope, L, D, B>(
        mut self,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        result: Result<(), ErrorCode>,
    ) -> ControlFlow<()>
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Retain<'d>,
    {
        use life::exchange::Id;
        use sark_core::life::owners::Projection;
        use sark_http::owner::{Change, Effect, cause::Acquire};
        let id = self.id();
        let place = ptr::from_mut(&mut self.entry.get_mut().entry);
        let task = match unsafe { &mut *place } {
            Entry::Streaming(task) => unsafe { ptr::from_mut(task).read() },
            _ => return ControlFlow::Break(()),
        };
        unsafe { server::raw::stop(place) };
        drop(task);
        let cancel =
            native
                .h3
                .ingress()
                .cancelled(native.conn, id.stream_id(), native.life, native.handle);
        if !matches!(cancel, Ok(false)) {
            return self.finish(native, id, false, Ok(Outcome::Cancelled), cancel.err());
        }
        let outcome = match result {
            Err(code) => Err(code),
            Ok(()) => match native.h3.h3_mut().reply().finish(id.target()) {
                Ok(charge) => {
                    Projection::new(native.life).apply(Effect::new(
                        Id::new(native.handle, id.stream_id()),
                        charge,
                        Change::StagingAcquired(Acquire::StreamChunk),
                    ));
                    Ok(Outcome::Completed)
                }
                Err(error) if native.h3.h3().queues.is_pressure(&error) => {
                    unsafe { place.write(Entry::Finishing) };
                    self.queue::<true, false>();
                    return native.flow();
                }
                Err(error) => Err(failure::response(native.life, native.handle, id, error)),
            },
        };
        self.finish(native, id, false, outcome, None)
    }

    pub(in crate::manifold) fn finish<'scope, L, D, B>(
        mut self,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        id: requests::Id,
        closing: bool,
        outcome: Result<Outcome, ErrorCode>,
        cancel: Option<ErrorCode>,
    ) -> ControlFlow<()>
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use life::exchange::Id;
        let finished = self.entry.get().finished;
        let removed = if closing || finished {
            self.remove();
            Some(finished)
        } else {
            self.idle();
            None
        };
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(code) => {
                if let Err(error) =
                    session::discard_response(native.h3, native.life, native.handle, id.stream_id())
                {
                    manifold::close_connection_scoped(native.conn, error.code::<false>());
                }
                Projection::new(native.life, native.handle).reset(native.conn, id.target(), code);
                Outcome::Rejected
            }
        };
        let retired = match removed {
            Some(finished) => finish::removed(
                native.h3,
                native.deadline,
                native.now,
                native.conn,
                id,
                !finished,
            ),
            None => finish::retained(native.deadline, id, native.now),
        };
        Id::new(native.handle, id.stream_id()).retire(native.life, outcome);
        if let Err(error) = retired {
            manifold::close_connection_scoped(native.conn, error.code());
        }
        if let Some(code) = cancel {
            if let Err(discard) =
                session::discard_response(native.h3, native.life, native.handle, id.stream_id())
            {
                manifold::close_connection_scoped(native.conn, discard.code::<false>());
            }
            manifold::close_connection_scoped(native.conn, code);
            return ControlFlow::Break(());
        }
        native.flow()
    }
}

unsafe impl<'d, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8>
    depot::raw::Hooks for Occupied<'_, 'd, A, M, ID>
{
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((&self.entry, index))
        };
        let slot = Live::project_raw(live);
        unsafe { &*ptr::addr_of!((*slot).ready) }
    }
}
