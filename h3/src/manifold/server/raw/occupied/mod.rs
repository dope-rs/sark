use crate::{
    conn::{Refusal, io::replies::Pending},
    frame::ErrorCode,
    manifold::{
        self,
        encoder::pending::Initial,
        owners::Projection,
        requests,
        server::{
            self, failure,
            lane::Plan,
            session::{self, retire},
            task::ingress::{self, head},
        },
    },
};
use dope::core::executor::task::storage::fixed::schedule;
use dope_quic::stream::release;
use o3::{depot::arena::slab::key, mem::slot};
use sark_core::{
    deadline::timeline::Transition,
    life::{self, Mode as _, Outcome, exchange},
    manifold::task::{
        self,
        response::{self, State::Complete},
    },
};
use sark_http::payload::response::status::Code;
use std::{
    ops::{ControlFlow, Deref, DerefMut},
    ptr,
};

mod book;
mod entry;
pub(in crate::manifold) use book::Book;
pub(super) use book::{Payload, Reserved, Slot};
pub(in crate::manifold) use entry::Entry;

pub struct Occupied<'a, 'd, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8> {
    row: book::Row<'a, 'd, A, M, ID>,
    pub(in crate::manifold) key: key::Handle<requests::Tag>,
    pub(in crate::manifold) slot: *mut Slot<'d, A, M, ID>,
}

impl<'d, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8> Deref
    for Occupied<'_, 'd, A, M, ID>
{
    type Target = Slot<'d, A, M, ID>;

    fn deref(&self) -> &Self::Target {
        unsafe { &*self.slot }
    }
}

impl<'d, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8> DerefMut
    for Occupied<'_, 'd, A, M, ID>
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        unsafe { &mut *self.slot }
    }
}

impl<'d, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8>
    Occupied<'_, 'd, A, M, ID>
{
    pub(in crate::manifold) fn id(&self) -> requests::Id {
        use requests::Id;
        Id::from_entry(self.identity, self.key)
    }

    pub(super) fn idle(&mut self) {
        self.row.idle();
    }

    pub(super) fn queue<const WAIT: bool, const ROTATE: bool>(&mut self) {
        self.row.queue::<WAIT, ROTATE>();
    }

    pub(super) fn wake_if_idle(self) {
        self.row.wake_if_idle();
    }

    pub(in crate::manifold) fn remove<const QUEUED: bool>(self) {
        self.row.retire();
    }

    pub(super) fn stop(mut self) {
        if self.finished {
            self.remove::<true>();
        } else {
            self.idle();
        }
    }

    pub fn reserve(&mut self) {
        self.idle();
        self.entry = Entry::Reserved;
    }

    /// # Safety
    /// The entry owns vacant payload storage. A resident response already occupies its payload.
    pub(super) unsafe fn send_reply<'pending, const RESIDENT: bool, X>(
        mut self,
        tag: *mut u8,
        id: requests::Id,
        owner: slot::Occupied<'pending, Pending<'d, Initial<M>>>,
        closing: bool,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) -> ControlFlow<()>
    where
        X: Plan<'d, ID, App = A, Retention = M>,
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
    pub(super) unsafe fn stream<'plane, const RESIDENT: bool, T, S, X, const N: usize>(
        mut self,
        slot: *mut Slot<'d, A, M, ID>,
        id: requests::Id,
        owner: slot::Occupied<'_, Pending<'d, Initial<M>>>,
        stored: server::raw::Installed<'plane, '_, 'd, A::Task, A::Queued, T, ID, N>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) -> ControlFlow<()>
    where
        T: schedule::raw::Variant<A::Queued, Value = task::Body<T, S>>,
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        let root = unsafe { ptr::addr_of_mut!((*slot).entry) };
        let (task, mut entry, quota) = stored;
        let outcome = match native.send(owner, id) {
            Ok(ControlFlow::Break(owner)) => {
                unsafe {
                    Entry::hold_task::<RESIDENT, _, _>(
                        root.cast(),
                        owner,
                        task,
                        Entry::Initial((), ()),
                    )
                };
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
        quota.discard(entry);
        drop(task);
        self.finish(native, id, false, outcome, None)
    }

    /// # Safety
    /// The tag identifies this request's entry and is covered by the same payload loan as send_reply.
    pub(super) unsafe fn publish<const RESIDENT: bool, X>(
        self,
        tag: *mut u8,
        id: requests::Id,
        reply: slot::Occupied<'_, Pending<'d, Initial<M>>>,
        closing: bool,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) -> ControlFlow<()>
    where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        let cancel = ingress::cancelled(native, id);
        if !matches!(cancel, Ok(false)) {
            if RESIDENT {
                drop(reply);
            } else {
                Pending::discard(reply, native.h3.h3_mut().reply(), (id.target(), None));
            }
            return self.finish(native, id, closing, Ok(Outcome::Cancelled), cancel.err());
        }
        unsafe { self.send_reply::<RESIDENT, X>(tag, id, reply, closing, native) }
    }

    pub fn status<'scope, X>(self, code: Code, native: &mut head::Head<'_, 'scope, 'd, X, ID>)
    where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        let id = self.id();
        let mut selected = self;
        selected.entry = Entry::Responding(code);
        selected.queue::<false, false>();
        if native
            .deadline
            .stage(id.entry(), Transition::ResponseReady, native.now)
            .is_err()
        {
            native.close(ErrorCode::Internal);
        }
    }

    pub fn guarded<'scope, X>(
        mut self,
        reply: slot::Occupied<'_, Pending<'d, Initial<M>>>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
    ) where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        let id = self.id();
        if native
            .deadline
            .stage(id.entry(), Transition::ResponseReady, native.now)
            .is_err()
        {
            let code = ErrorCode::Internal;
            Pending::discard(reply, native.h3.h3_mut().reply(), (id.target(), None));
            self.reserve();
            return native.close(code);
        }
        let tag = ptr::from_mut(&mut self.entry).cast();
        let _ = unsafe { self.publish::<false, X>(tag, id, reply, true, native) };
    }

    pub fn reject_input<'scope, X>(
        mut self,
        code: ErrorCode,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
    ) where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        let id = self.id();
        let Some(resident) = native.reject_input(id, code) else {
            return;
        };
        let proof = native
            .life
            .body(exchange::Id::new(native.handle, id.stream_id()));
        self.entry = Entry::Stopped;
        self.remove::<true>();
        drop(proof);
        native.rejected(id, resident, code);
    }

    pub fn reject<'scope, X>(
        self,
        error: task::Error<A::Admission>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
    ) where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        let id = self.id();
        let retained = !self.finished;
        self.stop();
        use crate::manifold::owners::Projection;
        use sark_core::route::Reject;

        let code = match Reject::from(error) {
            Reject::Unavailable | Reject::PayloadTooLarge => ErrorCode::ExcessiveLoad,
            Reject::BadRequest => ErrorCode::Message,
            Reject::Internal => ErrorCode::Internal,
        };
        Projection::new(native.life, native.handle).reset(native.conn, id.target(), code);
        native.retired(id, retained);
    }

    pub(super) fn end_body<const RETRY: bool, X>(
        mut self,
        id: requests::Id,
        send: bool,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) -> ControlFlow<()>
    where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        let place = ptr::from_mut(&mut self.entry);
        match unsafe { &mut *place } {
            Entry::Streaming(task) if !RETRY => drop(unsafe { server::raw::withdraw(place, task) }),
            Entry::Finishing if RETRY => {}
            _ => return ControlFlow::Break(()),
        }
        let (outcome, cancel) = match ingress::cancelled(native, id) {
            Ok(false) if send => {
                let outcome = match native.h3.h3_mut().reply().finish(id.target()) {
                    Ok(()) => Ok(Outcome::Completed),
                    Err(Refusal::Pressure(_)) => {
                        if !RETRY {
                            unsafe { place.write(Entry::Finishing) };
                        }
                        self.queue::<true, false>();
                        return native.flow();
                    }
                    Err(Refusal::Fatal(error)) => {
                        Err(failure::response(native.life, native.handle, id, &error))
                    }
                };
                (outcome, None)
            }
            Ok(false) => (Err(ErrorCode::Internal), None),
            cancel => (Ok(Outcome::Cancelled), cancel.err()),
        };
        if RETRY {
            unsafe { server::raw::stop(place) };
        }
        self.finish(native, id, false, outcome, cancel)
    }

    pub(in crate::manifold) fn finish<'scope, X>(
        mut self,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
        id: requests::Id,
        closing: bool,
        outcome: Result<Outcome, ErrorCode>,
        cancel: Option<ErrorCode>,
    ) -> ControlFlow<()>
    where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        use life::exchange::Id;
        let finished = self.finished;
        let removed = if closing || finished {
            self.remove::<true>();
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
            Some(finished) => retire::removed(
                native.h3,
                native.deadline,
                native.now,
                native.conn,
                id,
                !finished,
            ),
            None => retire::retained(native.deadline, id, native.now),
        };
        Id::new(native.handle, id.stream_id()).retire(native.life, outcome);
        if let Err(code) = retired {
            manifold::close_connection_scoped(native.conn, code);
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
