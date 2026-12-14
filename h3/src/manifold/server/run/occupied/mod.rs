use crate::{
    conn::Refusal,
    frame::ErrorCode,
    manifold::{
        self, Staged,
        owners::Projection,
        requests,
        server::{
            Handle, failure,
            lane::Plan,
            session,
            task::ingress::{self, head},
        },
    },
};
use dope_quic::stream::release;
use o3::depot::arena::slab::key;
use sark_core::{
    body::credit::Origin,
    http::payload::response::status::Code,
    life::{Mode as _, Outcome, exchange},
    manifold::{
        deadline::timeline::Transition,
        schedule::seat::exchange::{Bound, Clock},
        task::{
            Storage as _,
            entry::Attached,
            response::{self, State::Complete},
        },
    },
};
use std::ops::{ControlFlow, Deref, DerefMut};

mod book;
mod states;
pub(in crate::manifold) use book::Book;
pub(super) use book::Slot;
pub(in crate::manifold) use states::Entry;

type Row<'a, 'd, A, M, const ID: u8, O, E> =
    Bound<'a, 'd, key::Handle<requests::Tag>, Slot<'d, A, M, ID, O>, { book::LANES }, E>;

pub struct Occupied<
    'a,
    'd,
    A: super::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
    O: Origin,
    E: Clock<'d>,
> {
    pub(in crate::manifold::server) row: Row<'a, 'd, A, M, ID, O, E>,
}

impl<'d, A: super::Application<'d, ID>, M: release::Mode, const ID: u8, O: Origin, E: Clock<'d>>
    Deref for Occupied<'_, 'd, A, M, ID, O, E>
{
    type Target = Slot<'d, A, M, ID, O>;

    fn deref(&self) -> &Self::Target {
        self.row.get()
    }
}

impl<'d, A: super::Application<'d, ID>, M: release::Mode, const ID: u8, O: Origin, E: Clock<'d>>
    DerefMut for Occupied<'_, 'd, A, M, ID, O, E>
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.row.get_mut()
    }
}

impl<'a, 'd, A: super::Application<'d, ID>, M: release::Mode, const ID: u8, O: Origin, E: Clock<'d>>
    From<Row<'a, 'd, A, M, ID, O, E>> for Occupied<'a, 'd, A, M, ID, O, E>
{
    fn from(row: Row<'a, 'd, A, M, ID, O, E>) -> Self {
        Self { row }
    }
}

impl<'d, A: super::Application<'d, ID>, M: release::Mode, const ID: u8, O: Origin, E: Clock<'d>>
    Occupied<'_, 'd, A, M, ID, O, E>
{
    pub(in crate::manifold) fn id(&self) -> requests::Id {
        use requests::Id;
        Id::from_entry(self.identity, self.row.key())
    }

    pub(super) fn idle(&mut self) {
        self.row.idle();
    }

    pub(super) fn queue<const WAIT: bool, const ROTATE: bool>(&mut self) {
        let lane = book::lane_index::<WAIT>();
        if WAIT || ROTATE || self.row.lane() != Some(lane) {
            self.row.move_to_back(lane);
        }
    }

    pub(super) fn wake_if_idle(mut self) {
        if self.row.lane().is_none() {
            self.row.move_to_back(book::lane_index::<false>());
        }
    }

    pub(in crate::manifold) fn remove(self) {
        self.row.retire();
    }

    pub(super) fn stop(mut self, closing: bool) -> head::Retirement {
        use head::Retirement;
        let finished = self.finished;
        if closing || finished {
            self.remove();
            Retirement::Removed { discard: !finished }
        } else {
            self.row.disarm();
            self.idle();
            Retirement::Retained
        }
    }

    pub fn reserve(&mut self) {
        self.idle();
        self.entry = Entry::Reserved;
    }

    pub(super) fn send_reply<X>(
        mut self,
        id: requests::Id,
        mut owner: Staged<'_, 'd, M>,
        closing: bool,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) -> ControlFlow<()>
    where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        let outcome = match native.send(owner.get_mut(), id) {
            Ok(ControlFlow::Break(())) => {
                let pending = owner.into_inner();
                if closing {
                    self.entry = Entry::Closing(pending);
                } else {
                    self.entry = Entry::Response(pending);
                }
                self.queue::<true, false>();
                return native.flow();
            }
            Ok(ControlFlow::Continue(Complete(outcome))) => Ok(outcome),
            Ok(ControlFlow::Continue(response::State::Streaming)) => Err(ErrorCode::Internal),
            Err(code) => Err(code),
        };
        drop(owner);
        self.finish(native, id, closing, outcome, None)
    }

    pub(super) fn stream<R, X, const N: usize>(
        mut self,
        id: requests::Id,
        mut owner: Staged<'_, 'd, M>,
        stored: super::Installed<'_, A::Task, R, N>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) -> ControlFlow<()>
    where
        R: Attached<Value = A::Queued, Target = Handle<'d, ID>>,
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        let (task, mut entry, quota) = stored;
        let outcome = match native.send(owner.get_mut(), id) {
            Ok(ControlFlow::Break(())) => {
                self.entry = Entry::Initial(owner.into_inner(), task);
                drop(entry);
                self.queue::<true, false>();
                return native.flow();
            }
            Ok(ControlFlow::Continue(response::State::Streaming))
                if A::Queued::clear_held(entry.value()).is_continue() =>
            {
                drop(owner);
                self.row
                    .transition(Transition::ResponseCommitted, native.now);
                self.entry = Entry::Streaming(task);
                entry.wake();
                self.idle();
                return native.flow();
            }
            Ok(ControlFlow::Continue(response::State::Streaming)) => Err(ErrorCode::Internal),
            Ok(ControlFlow::Continue(Complete(outcome))) => Ok(outcome),
            Err(code) => Err(code),
        };
        drop(owner);
        quota.release(entry.vacate());
        drop(task);
        self.finish(native, id, false, outcome, None)
    }

    pub(super) fn publish<X>(
        self,
        id: requests::Id,
        reply: Staged<'_, 'd, M>,
        closing: bool,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) -> ControlFlow<()>
    where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        match ingress::cancelled(native, id) {
            Ok(false) => self.send_reply(id, reply, closing, native),
            cancel => {
                head::discard(native, id, reply);
                self.finish(native, id, closing, Ok(Outcome::Cancelled), cancel.err())
            }
        }
    }

    pub fn status<'scope, X>(self, code: Code, native: &mut head::Head<'_, 'scope, 'd, X, ID>)
    where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        let mut selected = self;
        selected.entry = Entry::Responding(code);
        selected.queue::<false, false>();
        selected
            .row
            .transition(Transition::ResponseReady, native.now);
    }

    pub fn guarded<'scope, X>(
        mut self,
        reply: Staged<'_, 'd, M>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
    ) where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        let id = self.id();
        self.row.transition(Transition::ResponseReady, native.now);
        let _ = self.publish(id, reply, true, native);
    }

    pub fn reject_input<'scope, X>(
        self,
        code: ErrorCode,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
    ) where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        self.refuse(code, Outcome::Rejected, native);
    }

    pub(in crate::manifold) fn refuse<'scope, X>(
        mut self,
        code: ErrorCode,
        outcome: Outcome,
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
        self.remove();
        drop(proof);
        native.rejected(id, resident, code, outcome);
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
        if !RETRY {
            let Entry::Streaming(_) = self.entry else {
                return ControlFlow::Break(());
            };
            self.entry = Entry::Stopped;
        }
        let (outcome, cancel) = match ingress::cancelled(native, id) {
            Ok(false) if send => {
                let outcome = match native.h3.h3_mut().reply().finish(id.target()) {
                    Ok(()) => Ok(Outcome::Completed),
                    Err(Refusal::Pressure(_)) => {
                        if !RETRY {
                            self.entry = Entry::Finishing;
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
            self.entry = Entry::Stopped;
        }
        self.finish(native, id, false, outcome, cancel)
    }

    pub(in crate::manifold) fn finish<'scope, X>(
        self,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
        id: requests::Id,
        closing: bool,
        outcome: Result<Outcome, ErrorCode>,
        cancel: Option<ErrorCode>,
    ) -> ControlFlow<()>
    where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        let fate = self.stop(closing);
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
        native.retired(id, fate, outcome);
        if let Some(code) = cancel {
            if let Err(discard) =
                session::discard_response(native.h3, native.life, native.handle, id.stream_id())
            {
                manifold::close_connection_scoped(native.conn, discard.code::<false>());
            }
            native.close(code);
            return ControlFlow::Break(());
        }
        native.flow()
    }
}
