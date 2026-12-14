use crate::session::output::Polling;
use crate::{
    Content, pump,
    server::deadline,
    session::{self, AfterSend, Dispatch, Request, Run, output, serve::Receive, upgrade},
    switch::{self, Engine},
    wire::{head::Connection, recv::BODY_CAPACITY},
};
use dope::manifold::network::conn::setup::Native;
use dope::{
    core::driver::{self, route::Identity},
    manifold::{
        app::receive::Outcome,
        network::{
            conn::{
                Stated,
                egress::{Pending, exec, reserve},
                slot::types::CloseGate,
            },
            listener::{
                conn::{self, write::HEADER_CAPACITY},
                handler::Drain,
            },
            wire::{self, receive::scoped},
        },
    },
    net::link::egress::data,
};
use o3::buffer::bytes::window;
use o3::buffer::{resident, segments, storage, write::consume::Consume as _};
use sark_core::{
    http::preface::Prefix,
    life::{self, audit::Snapshot, sequence},
    manifold::duplex::{self, machine},
};
use std::{mem, pin::Pin};

pub struct Conn<'d, R, A, S, T> {
    pub recv: window::Snapshot<BODY_CAPACITY>,
    pub prefix: Prefix,
    pub receive: Receive,
    pub state: R,
    pub response: output::Response<'d, A, S>,
    pub transitions: T,
}

impl<'d, R: Request, A: output::Activity, S, T> Conn<'d, R, A, S, T> {
    pub fn can_resume(&self) -> bool {
        self.state.has_work()
            || (self.response.connection == Connection::KeepAlive && !self.recv.is_empty())
    }

    pub fn has_work(&self) -> bool {
        self.can_resume() || self.response.reason.is_some() || self.response.active.is_active()
    }

    pub(super) fn next_send(&self, mode: switch::Mode) -> session::Resume<'d> {
        if !matches!(mode, switch::Mode::Http) {
            session::Resume::Idle
        } else if let Some(reason) = self.response.reason {
            session::Resume::Reason(reason)
        } else if self.response.connection == Connection::KeepAlive && self.can_resume() {
            session::Resume::Input
        } else {
            session::Resume::Idle
        }
    }

    fn sent(&self, mode: switch::Mode) -> session::Sent<'d> {
        if !matches!(mode, switch::Mode::Raw(_)) && self.response.active.is_active() {
            session::Sent::Poll
        } else {
            session::Sent::Resume(self.next_send(mode))
        }
    }

    pub fn after_send<ID: Identity, L: deadline::Mode<'d, ID>>(&self) -> Option<AfterSend<'d>>
    where
        T: Engine<'d>,
    {
        let mode = self.transitions.mode();
        let sent = self.sent(mode);
        (!L::IDLE_SEND
            || !matches!(mode, switch::Mode::Http)
            || !matches!(sent, session::Sent::Resume(session::Resume::Idle)))
        .then_some(AfterSend { mode, sent })
    }
}

impl<'d, R, A, S, T, Duplex: duplex::Session<'d>> Conn<'d, R, A, S, T>
where
    T: Engine<'d, Live = machine::Machine<'d, Duplex>>,
{
    pub fn close_gate(&self) -> CloseGate
    where
        R: Request,
        A: output::Activity,
    {
        if self.receive.discard != 0 || self.has_work() {
            return CloseGate::Deferred;
        }
        match self.transitions.raw() {
            Ok(raw) if raw.progress() == machine::Progress::Finished => CloseGate::Immediate,
            Err(switch::Mode::Http) => CloseGate::Immediate,
            Ok(_) | Err(switch::Mode::Switching(_)) => CloseGate::Deferred,
        }
    }

    pub fn drained<'w, ID, W>(
        &mut self,
        ctx: &mut conn::Drained<'_, 'w, 'd, ID, W, impl Native<'d>>,
    ) -> machine::Progress
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
    {
        if let Some(raw) = self.transitions.commit() {
            if let Ok(tail) = storage::NonEmpty::try_new(mem::take(&mut self.recv).freeze()) {
                match raw.input() {
                    machine::Access::Vacant(slot) => {
                        let tail =
                            storage::NonEmpty::<storage::Shared<resident::State<'d>>>::from(tail);
                        slot.commit(segments::raw::Data::from(tail));
                    }
                    machine::Access::Blocked => {
                        ctx.close_after();
                        return machine::Progress::Idle;
                    }
                }
            }
            return raw.progress();
        }
        match self.transitions.raw() {
            Ok(raw) => raw.progress(),
            Err(switch::Mode::Http | switch::Mode::Switching(_)) => machine::Progress::Idle,
        }
    }
}

impl<'d, R: Request, A: output::Activity, S, T, Duplex: duplex::Session<'d>> Conn<'d, R, A, S, T>
where
    T: Engine<'d, Live = machine::Machine<'d, Duplex>>,
{
    pub fn activate<'w, const N: usize, ID, W, L, D>(
        &mut self,
        worker: &mut session::Worker<'_, D, L>,
        ctx: &mut session::Context<'_, 'w, 'd, D, ID, W, L>,
        driver: &mut driver::Local<'d>,
        scratch: [&mut Vec<u8>; N],
    ) where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: deadline::Mode<'d, ID, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        const {
            assert!(N <= 1 && N <= T::SCRATCH);
        }
        let id = ctx.id();
        let now = worker.life.begin(driver.driver_ref().clock().now());
        let progress = match self.transitions.raw_mut() {
            Ok(raw) => {
                let mut empty = Vec::new();
                let buffer = scratch.into_iter().next().unwrap_or(&mut empty);
                if ctx.control().is_closing() {
                    upgrade::finish(raw, ctx, driver, buffer);
                } else if !matches!(upgrade::flush(raw, ctx, driver, buffer), Outcome::Continue) {
                    ctx.close_after(Stated::Handler);
                }
                Default::default()
            }
            Err(switch::Mode::Switching(_)) => Default::default(),
            Err(switch::Mode::Http) => {
                if self.response.reason.is_some() || self.can_resume() {
                    let mode = switch::Mode::Http;
                    let sent = self.sent(mode);
                    worker.send::<true, _, _>(self, (id, now), ctx, driver, mode, sent)
                } else {
                    let _ =
                        worker.poll::<true, _, _>(&mut self.response, ctx, driver, Polling::Ready);
                    Default::default()
                }
            }
        };
        let deadline = worker.life.finish(id, now, progress.head, progress.body);
        if let Err(cause) = deadline.try_apply(ctx, now) {
            ctx.reject(conn::Failure::Deadline(cause));
        }
    }

    pub fn receive_head<'scope, 'w, const N: usize, ID, W, L, D>(
        &mut self,
        worker: &mut session::Worker<'_, D, L>,
        mut ctx: session::Context<'_, 'w, 'd, D, ID, W, L>,
        mut head: scoped::Head<'scope, 'w, 'd, W, ID::Path>,
        driver: &mut driver::Local<'d>,
        mut scratch: [&mut Vec<u8>; N],
    ) -> Result<Outcome, scoped::Pending<'scope>>
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: deadline::Mode<'d, ID, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        use dope::manifold::app::receive::Failure;

        const {
            assert!(N == T::SCRATCH);
        }
        loop {
            let outcome = 'receive: {
                let mode = if let Some(buffer) = scratch.first_mut() {
                    match self.transitions.raw_mut() {
                        Ok(raw) => {
                            if raw.hold() == machine::Hold::Held {
                                return Ok(Outcome::CloseAfter);
                            }
                            let slot = match raw.input() {
                                machine::Access::Vacant(slot) => slot,
                                machine::Access::Blocked => {
                                    return Ok(Outcome::Failed(Failure::Contract));
                                }
                            };
                            if let Err(error) = pump::retain(slot, head.view(), *head.budget()) {
                                return Ok(Outcome::Failed(Failure::Hold(error)));
                            }
                            break 'receive upgrade::flush(raw, &mut ctx, driver, buffer);
                        }
                        Err(switch::Mode::Switching(_)) => return Err(head.defer()),
                        Err(switch::Mode::Http) => switch::Mode::Http,
                    }
                } else {
                    self.transitions.mode()
                };
                let bytes = head.input().as_ref();
                let mut tail = pump::Tail::Empty;
                match self.read(worker, &mut ctx, bytes, driver, &mut tail, mode) {
                    Outcome::Continue => {
                        tail.handoff(&mut self.transitions, head.input(), head.budget())
                    }
                    end @ (Outcome::CloseAfter | Outcome::Failed(_)) => end,
                }
            };
            match outcome {
                Outcome::Continue => {}
                outcome @ (Outcome::CloseAfter | Outcome::Failed(_)) => return Ok(outcome),
            }
            let next = match head.finish() {
                Ok(Some(next)) => next,
                Ok(None) => return Ok(Outcome::Continue),
                Err(error) => return Ok(Outcome::Failed(Failure::Input(error))),
            };
            if ctx.pending() == Pending::Present
                || match self.transitions.raw() {
                    Ok(raw) => matches!(raw.access(), machine::Access::Blocked),
                    Err(switch::Mode::Switching(_)) => true,
                    Err(switch::Mode::Http) => false,
                }
            {
                return Err(next.defer());
            }
            head = next;
        }
    }

    pub fn eof<'w, const N: usize, B, X>(
        &mut self,
        ctx: &mut conn::Ctx<'_, 'w, 'd, X>,
        driver: &mut driver::Local<'d>,
        scratch: [&mut Vec<u8>; N],
    ) where
        'd: 'w,
        B: data::Payload<'d>,
        X: conn::Spec<'d, Body = Content<'d, B>, Tag: Default + 'd>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <X::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        const {
            assert!(N <= 1 && N <= T::SCRATCH);
        }
        self.receive.discard = 0;
        if self.receive.partial && !self.state.has_work() && !self.response.active.is_active() {
            self.receive.partial = false;
            self.recv.clear();
        }
        if T::SCRATCH != 0
            && !self.has_work()
            && let Ok(raw) = self.transitions.raw_mut()
        {
            upgrade::finish(
                raw,
                ctx,
                driver,
                scratch.into_iter().next().unwrap_or(&mut Vec::new()),
            );
        }
    }

    pub fn drain<'w, const N: usize, B, X>(
        &mut self,
        ctx: &mut conn::Ctx<'_, 'w, 'd, X>,
        driver: &mut driver::Local<'d>,
        scratch: [&mut Vec<u8>; N],
    ) -> Drain
    where
        'd: 'w,
        B: data::Payload<'d>,
        X: conn::Spec<'d, Body = Content<'d, B>, Tag: Default + 'd>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <X::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        const {
            assert!(N <= 1 && N <= T::SCRATCH);
        }
        if T::SCRATCH == 0 {
            let next = if self.has_work() {
                Drain::Pending
            } else {
                Drain::Complete
            };
            ctx.close_after(Stated::Drain);
            return next;
        }
        ctx.close_after(Stated::Drain);
        if let Ok(raw) = self.transitions.raw_mut() {
            return upgrade::finish(
                raw,
                ctx,
                driver,
                scratch.into_iter().next().unwrap_or(&mut Vec::new()),
            );
        }
        if self.can_resume() {
            return Drain::Pending;
        }
        if let Ok(raw) = self.transitions.staged_mut() {
            match raw.finish() {
                Ok(()) | Err(machine::FinishError::Finished) => return Drain::Pending,
                Err(machine::FinishError::Closed) if ctx.pending() == Pending::Present => {
                    return Drain::Pending;
                }
                Err(machine::FinishError::Closed) => {}
            }
        }
        if self.response.reason.is_some() || self.response.active.is_active() {
            Drain::Pending
        } else {
            Drain::Complete
        }
    }

    pub fn retired<ID, W, L, D>(&mut self, life: &mut L, ctx: conn::Retired<'_, 'd, ID>)
    where
        ID: Identity,
        W: wire::Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
    {
        let id = ctx.id();
        sequence::Mode::close(life, &mut self.response.session, id);
        if let Some(observer) = life.observer() {
            let (roots, bytes, chunks) = D::audit_input(&self.state);
            let (owners, staged) = D::audit_active(&self.response.active);
            let mut snapshot = Snapshot::default()
                .request(
                    roots,
                    self.recv.remaining() + bytes,
                    usize::from(!self.recv.is_empty()) + chunks,
                    roots,
                )
                .task(owners, owners, 0)
                .owners(owners)
                .stage_bytes(staged)
                .conn_ready(0)
                .wire_bytes(ctx.response_len());
            if owners == 0 {
                snapshot = snapshot.owner_bytes(0);
            }
            life::Observer::audit(observer, id, snapshot);
            life::Observer::observe(observer, life::Event::SessionClosed(id));
        }
    }

    pub fn close<ID, W, L, D>(&mut self, app: Pin<&mut D>, life: &mut L, id: conn::Id<'d, ID>)
    where
        ID: Identity,
        W: wire::Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
    {
        life.observe(life::Event::SessionClosing(id));
        if let Ok(raw) = self.transitions.raw_mut() {
            raw.retire();
            return;
        }
        D::cancel_input(&mut self.state, life);
        app.cancel(&mut self.response, life, id);
        self.recv = Default::default();
        self.receive.discard = 0;
        self.response.reason = None;
        self.response.connection = Connection::KeepAlive;
    }
}

impl<'d, R: Request, A: output::Activity, S, T: Engine<'d>> Conn<'d, R, A, S, T> {
    pub fn can_receive(&self) -> bool {
        matches!(self.transitions.mode(), switch::Mode::Http)
            && matches!(self.response.connection, Connection::Close)
            && !self.response.active.is_active()
            && self.response.reason.is_none()
    }

    fn read<'w, ID, W, L, D>(
        &mut self,
        worker: &mut session::Worker<'_, D, L>,
        ctx: &mut session::Context<'_, 'w, 'd, D, ID, W, L>,
        fresh: &[u8],
        driver: &mut driver::Local<'d>,
        tail: &mut pump::Tail<T::Staged>,
        mode: switch::Mode,
    ) -> Outcome
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: deadline::Mode<'d, ID, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        let id = ctx.id();
        let now = worker.life.begin(driver.driver_ref().clock().now());
        let (result, progress) = 'read: {
            let (error, cause) = match mode {
                switch::Mode::Http => {
                    break 'read worker.run(self, (id, now), ctx, fresh, driver, tail);
                }
                switch::Mode::Switching(kind) => {
                    match pump::Operation::Switch(kind).write(&mut self.recv, fresh) {
                        Ok(()) => break 'read (Run::Continue, Default::default()),
                        Err(error) => (error, Stated::Capacity),
                    }
                }
                switch::Mode::Raw(kind) => (pump::Reject::Raw(kind), Stated::Handler),
            };
            worker.life.diagnostic(&crate::wire::Failure::Pump(error));
            ctx.close_after(cause);
            (Run::Closed, Default::default())
        };
        let closed = matches!(result, Run::Closed);
        let root = worker.life.finish(id, now, progress.head, progress.body);
        match (closed, root.try_apply(ctx, now)) {
            (true, _) => Outcome::CloseAfter,
            (false, Ok(())) => Outcome::Continue,
            (false, Err(error)) => {
                ctx.reject(conn::Failure::Deadline(error));
                Outcome::CloseAfter
            }
        }
    }
}

impl<'d, R: Request, A: output::Activity, S> Conn<'d, R, A, S, switch::Disabled> {
    pub fn receive<'w, ID, W, L, D>(
        &mut self,
        worker: &mut session::Worker<'_, D, L>,
        ctx: &mut session::Context<'_, 'w, 'd, D, ID, W, L>,
        bytes: &[u8],
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: deadline::Mode<'d, ID, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = switch::Disabled>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        self.read(
            worker,
            ctx,
            bytes,
            driver,
            &mut pump::Tail::Empty,
            switch::Mode::Http,
        )
    }
}
