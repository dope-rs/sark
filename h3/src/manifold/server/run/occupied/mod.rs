use crate::{
    conn::{Refusal, io::replies::Pending},
    frame::ErrorCode,
    manifold::{
        self,
        encoder::pending::Initial,
        owners::Projection,
        requests,
        server::{
            failure,
            lane::Plan,
            session,
            task::ingress::{self, head},
        },
    },
};
use dope_quic::stream::release;
use o3::{
    depot::{arena::slab::key, map::keyed::exact::phase, queue::indexed::lanes::entry},
    mem::slot,
};
use sark_core::{
    body::credit::Origin,
    deadline::timeline::Transition,
    life::{Mode as _, Outcome, exchange},
    manifold::task::{
        Storage as _,
        response::{self, State::Complete},
    },
};
use sark_http::payload::response::status::Code;
use std::ops::{ControlFlow, Deref, DerefMut};

mod book;
mod states;
pub(in crate::manifold) use book::Book;
pub(super) use book::Slot;
pub(in crate::manifold) use states::Entry;

type Row<'a, 'd, A, M, const ID: u8, O> = entry::raw::Slot<
    'a,
    key::Handle<requests::Tag>,
    Slot<'d, A, M, ID, O>,
    { book::LANES },
    phase::Occupied,
>;

pub struct Occupied<
    'a,
    'd,
    A: super::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
    O: Origin,
> {
    row: Row<'a, 'd, A, M, ID, O>,
}

impl<'d, A: super::Application<'d, ID>, M: release::Mode, const ID: u8, O: Origin> Deref
    for Occupied<'_, 'd, A, M, ID, O>
{
    type Target = Slot<'d, A, M, ID, O>;

    fn deref(&self) -> &Self::Target {
        self.row.get()
    }
}

impl<'d, A: super::Application<'d, ID>, M: release::Mode, const ID: u8, O: Origin> DerefMut
    for Occupied<'_, 'd, A, M, ID, O>
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.row.get_mut()
    }
}

impl<'a, 'd, A: super::Application<'d, ID>, M: release::Mode, const ID: u8, O: Origin>
    From<Row<'a, 'd, A, M, ID, O>> for Occupied<'a, 'd, A, M, ID, O>
{
    fn from(row: Row<'a, 'd, A, M, ID, O>) -> Self {
        Self { row }
    }
}

impl<'d, A: super::Application<'d, ID>, M: release::Mode, const ID: u8, O: Origin>
    Occupied<'_, 'd, A, M, ID, O>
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
        mut owner: slot::Occupied<'_, Pending<'d, Initial<M>>>,
        closing: bool,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) -> ControlFlow<()>
    where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        let outcome = match native.send(owner.get_mut(), id) {
            Ok(ControlFlow::Break(())) => {
                self.entry = if closing {
                    Entry::Closing(owner.into_inner())
                } else {
                    Entry::Response(owner.into_inner())
                };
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

    pub(super) fn stream<'plane, X, const N: usize>(
        mut self,
        id: requests::Id,
        mut owner: slot::Occupied<'_, Pending<'d, Initial<M>>>,
        stored: super::Installed<'plane, '_, 'd, A::Task, A::Queued, ID, N>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) -> ControlFlow<()>
    where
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
        quota.discard(entry);
        drop(task);
        self.finish(native, id, false, outcome, None)
    }

    pub(super) fn publish<X>(
        self,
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
            Pending::discard(&reply, native.h3.h3_mut().reply(), (id.target(), None));
            drop(reply);
            return self.finish(native, id, closing, Ok(Outcome::Cancelled), cancel.err());
        }
        self.send_reply(id, reply, closing, native)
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
            Pending::discard(&reply, native.h3.h3_mut().reply(), (id.target(), None));
            drop(reply);
            self.reserve();
            return native.close(code);
        }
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
            manifold::close_connection_scoped(native.conn, code);
            return ControlFlow::Break(());
        }
        native.flow()
    }
}
