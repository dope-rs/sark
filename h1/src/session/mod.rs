use crate::{
    pump,
    server::{date, deadline},
    switch::{self, Engine},
    wire::{head::Connection, recv},
};
use dope::{
    core::driver::{self, route::Identity},
    manifold::{
        app::receive::Outcome,
        network::{
            conn::{
                egress::{self, Pending, exec, reserve},
                slot::types::CloseGate,
            },
            listener::{
                conn::{
                    self,
                    write::{self, HEADER_CAPACITY},
                },
                handler::Drain,
            },
            wire::{self, receive::scoped},
        },
    },
    net::link::egress::data,
};
use o3::buffer::{self, resident, segments, storage, write::consume::Consume as _};
use o3::mem::slot::Occupied;
use sark_core::{
    duplex::{self, machine},
    life::{self, audit::Snapshot, sequence},
    manifold::Content,
};
use std::{mem, pin::Pin};

mod check;
mod dispatch;
pub mod output;
pub mod raw;
mod request;
mod turn;
mod upgrade;
mod writer;

pub use check::Check;
pub use dispatch::Dispatch;
pub use request::Request;
use request::{extend, fragment};
pub use writer::Writer;
use writer::{MINIMUM, commit_fixed, commit_inline, copied, publish, reject, retire};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Flow {
    Continue,
    Admitted,
    Closed,
}

type Completion = Result<Result<Flow, egress::Failure>, pump::Reject>;

type Empty<'out, 'a, 'w, 'd, ID, W, B, K, M> = Occupied<
    'out,
    write::raw::Output<
        'a,
        'w,
        'd,
        ID,
        W,
        B,
        K,
        M,
        reserve::Capacity<HEADER_CAPACITY>,
        <M as exec::Mode>::Bound,
    >,
>;

type Full<'out, 'a, 'w, 'd, ID, W, B, K, M, const MEASURED: bool = false> = Occupied<
    'out,
    write::raw::Output<
        'a,
        'w,
        'd,
        ID,
        W,
        B,
        K,
        M,
        reserve::Capacity<HEADER_CAPACITY>,
        <M as exec::Mode>::Bound,
        true,
        MEASURED,
    >,
>;

pub struct Conn<'d, R, A, S, T> {
    pub recv: recv::Buffer,
    pub receive: raw::Receive,
    pub state: R,
    pub response: output::raw::Response<'d, A, S>,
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
        ctx: &mut conn::Drained<'_, 'w, 'd, ID, W>,
    ) -> machine::Progress
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
    {
        if let Some(raw) = self.transitions.commit() {
            if let Some(tail) = mem::take(&mut self.recv).into_shared() {
                match raw.input() {
                    machine::Access::Vacant(slot) => {
                        // SAFETY: into_shared yielded this nonempty suffix of the same buffer.
                        let tail = unsafe { buffer::raw::Source::nonempty(tail) };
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
    pub fn notify<'w, const ACTIVATE: bool, const N: usize, ID, W, L, D>(
        &mut self,
        app: Pin<&mut D>,
        life: &mut L,
        clock: &&date::Clock,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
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
        let now = life.begin(driver.driver_ref().clock().now());
        let progress = if ACTIVATE {
            match self.transitions.raw_mut() {
                Ok(raw) => {
                    let mut empty = Vec::new();
                    let buffer = scratch.into_iter().next().unwrap_or(&mut empty);
                    if ctx.control().is_closing() {
                        upgrade::finish(raw, ctx, driver, buffer);
                    } else if !matches!(upgrade::flush(raw, ctx, driver, buffer), Outcome::Continue)
                    {
                        ctx.close_after();
                    }
                    Default::default()
                }
                Err(switch::Mode::Switching(_)) => Default::default(),
                Err(switch::Mode::Http) => {
                    if self.response.reason.is_some() || self.can_resume() {
                        turn::send(self, app, life, *clock, ctx, driver, true)
                    } else {
                        turn::activate(&mut self.response, app, life, *clock, ctx, driver, true);
                        Default::default()
                    }
                }
            }
        } else if matches!(self.transitions.mode(), switch::Mode::Raw(_)) {
            Default::default()
        } else {
            turn::send(self, app, life, *clock, ctx, driver, false)
        };
        let deadline = life.finish(id, now, progress.head, progress.body);
        if let Err(cause) = deadline.try_apply(ctx, now) {
            ctx.reject(conn::Failure::Deadline(cause));
        }
    }

    pub fn receive_head<'scope, 'w, const N: usize, ID, W, L, D>(
        &mut self,
        mut app: Pin<&mut D>,
        life: &mut L,
        clock: &&date::Clock,
        mut ctx: conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        mut head: scoped::Head<'scope, 'w, 'd, W>,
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
                for buffer in &mut scratch {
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
                            if let Err(error) = upgrade::retain(slot, &head, None) {
                                return Ok(Outcome::Failed(Failure::Hold(error)));
                            }
                            break 'receive upgrade::flush(raw, &mut ctx, driver, buffer);
                        }
                        Err(switch::Mode::Switching(_)) => return Err(head.defer()),
                        Err(switch::Mode::Http) => {}
                    }
                }
                let bytes = head.input().as_ref();
                let mut tail = pump::Tail::Empty;
                let flow = self.receive(
                    app.as_mut(),
                    life,
                    *clock,
                    &mut ctx,
                    bytes,
                    driver,
                    &mut tail,
                );
                match (flow, tail) {
                    (Flow::Closed, _) => Outcome::CloseAfter,
                    (_, pump::Tail::Empty) => Outcome::Continue,
                    (_, pump::Tail::Handoff { range, .. }) => {
                        upgrade::handoff(&mut self.transitions, &head, range)
                    }
                }
            };
            match outcome {
                Outcome::Continue => {}
                outcome @ (Outcome::CloseAfter | Outcome::Failed(_)) => return Ok(outcome),
            }
            let rest = match head.finish() {
                Ok(rest) => rest,
                Err(error) => return Ok(Outcome::Failed(Failure::Input(error))),
            };
            if ctx.pending() == Pending::Present
                || match self.transitions.raw() {
                    Ok(raw) => matches!(raw.access(), machine::Access::Blocked),
                    Err(switch::Mode::Switching(_)) => true,
                    Err(switch::Mode::Http) => false,
                }
            {
                rest.settle()?;
                return Ok(Outcome::Continue);
            }
            let Some(next) = rest.head() else {
                return Ok(Outcome::Continue);
            };
            head = next;
        }
    }

    pub fn eof<'w, const N: usize, ID, W, B, K, M>(
        &mut self,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, B>, K, M>,
        driver: &mut driver::Local<'d>,
        scratch: [&mut Vec<u8>; N],
    ) where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
    {
        const {
            assert!(N <= 1 && N <= T::SCRATCH);
        }
        self.receive.discard = 0;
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

    pub fn drain<'w, const N: usize, ID, W, B, K, M>(
        &mut self,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, B>, K, M>,
        driver: &mut driver::Local<'d>,
        scratch: [&mut Vec<u8>; N],
    ) -> Drain
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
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
            ctx.close_after();
            return next;
        }
        ctx.close_after();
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
            if let Ok((finish, ())) = raw.finish(()) {
                finish.commit();
            }
            return Drain::Pending;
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
                .conn_ready(0);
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
        self.state.clear();
        self.receive.ranges.clear();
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

    pub fn receive<'w, ID, W, L, D>(
        &mut self,
        mut app: Pin<&mut D>,
        life: &mut L,
        clock: &date::Clock,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        fresh: &[u8],
        driver: &mut driver::Local<'d>,
        tail: &mut pump::Tail<T::Staged>,
    ) -> Flow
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
        let now = life.begin(driver.driver_ref().clock().now());
        let (flow, progress) = turn::run(self, app.as_mut(), life, clock, ctx, fresh, driver, tail);
        if matches!(flow, Flow::Admitted) {
            turn::activate(&mut self.response, app, life, clock, ctx, driver, true);
        }
        let root = life.finish(id, now, progress.head, progress.body);
        match (flow, root.try_apply(ctx, now)) {
            (Flow::Closed, _) => Flow::Closed,
            (flow, Ok(())) => flow,
            (_, Err(error)) => {
                ctx.reject(conn::Failure::Deadline(error));
                Flow::Closed
            }
        }
    }
}
