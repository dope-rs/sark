use std::{mem, mem::MaybeUninit, ops::ControlFlow};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        connection::egress::{exec, reserve},
        listener::conn::{self, write::{self, Measurement, Output, HEADER_CAPACITY}},
        wire,
    },
    net::link::egress::{Charge, data},
};
use o3::{buffer::{hold, resident::bound, write::consume::Consume as _}, mem::slot};
use sark_core::life::{self, exchange, response::{Capture, Record}, sequence};
use sark_http::payload::fixed;
use crate::{
    pump,
    server::deadline::{Body, Head, Progress},
    switch::{self, Engine},
    wire::{head::Connection, parsing, recv, Failure},
};
use super::{Conn, Flow, Framing};

pub trait Request {
    fn has_body(&self) -> bool;
    fn has_work(&self) -> bool;
}

pub trait Activity {
    fn is_active(&self) -> bool;
}

#[repr(u8)]
pub enum Active<I, P> {
    Idle = 0,
    Task { key: I },
    Pending { key: I, value: P },
}

impl<I, P> Activity for Active<I, P> {
    fn is_active(&self) -> bool { !matches!(self, Self::Idle) }
}

impl Activity for () {
    fn is_active(&self) -> bool { false }
}

impl<T> Activity for Option<T> {
    fn is_active(&self) -> bool { self.is_some() }
}

pub fn reject<'d, C: Copy, L: sequence::Mode<C>, const HEAD: bool>(
    lifecycle: &mut L,
    exchange: exchange::Id<C, u64>,
    reason: parsing::Rejection<'d>,
    deferred: &mut Option<fixed::Body<'d>>,
) {
    if HEAD { lifecycle.reject(exchange); }
    else { exchange.retire(lifecycle, life::Outcome::Rejected); }
    *deferred = Some(match reason {
        parsing::Rejection::Close(reason) => reason,
        parsing::Rejection::Failed(cause) => {
            lifecycle.diagnostic(&cause);
            cause.body()
        }
    });
}

pub fn copied<C: Copy, L: sequence::Mode<C>>(
    lifecycle: &mut L,
    exchange: exchange::Id<C, u64>,
    fact: Record,
) -> usize {
    match fact {
        Record::Copied(copy) => {
            lifecycle.observe(life::Event::ResponseBodyCopied {
                exchange, read: copy.read, written: copy.written, cause: copy.cause,
            });
            copy.written
        }
        Record::Linked | Record::None => 0,
    }
}

pub fn commit_inline<C: Copy, L: sequence::Mode<C>>(
    lifecycle: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<C, u64>,
    capture: &mut L::Response,
) {
    let Some(record) = capture.record() else { return; };
    let written = copied(lifecycle, exchange, mem::take(record));
    lifecycle.commit_link(session, exchange, written,
        hold::Charge::default(), hold::Charge::default());
}

pub fn commit_fixed<C: Copy, L: sequence::Mode<C>>(
    lifecycle: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<C, u64>,
    capture: &mut L::Response,
    body: &fixed::Body<'_>,
) {
    let Some(record) = capture.record() else { return; };
    copied(lifecycle, exchange, mem::take(record));
    lifecycle.commit_link(session, exchange, body.len(),
        hold::Charge::default(), hold::Charge::default());
}

fn publish<'a, 'w, 'io, 'd: 'a + 'w, ID, W, B, K, M, G, S, L>(
    native: slot::Occupied<'_, Output<'a, 'w, 'io, 'd, ID, W, B, K, M,
        reserve::Capacity<HEADER_CAPACITY>, G, S, true>>,
    lifecycle: &mut L,
    session: &mut L::Session,
    id: conn::Id<'d, ID>,
    connection: Connection,
) -> Result<(), write::body::Failure>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy + Default + 'd,
    M: exec::Mode,
    G: bound::Bound,
    S: Measurement,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag = K>,
{
    let sent = lifecycle.staged_tag(session, id);
    let tag = sent.unwrap_or_default();
    if let Err(cause) = Output::try_publish(native, tag, connection.into()) {
        if let Some(tag) = sent && let Some((exchange, charge)) = lifecycle.transport(id, tag) {
            lifecycle.unstage(session, exchange, charge);
        }
        return Err(cause);
    }
    if let Some(tag) = sent && let Some((exchange, charge)) = lifecycle.transport(id, tag) {
        lifecycle.accept(session, exchange, charge);
    }
    Ok(())
}

impl<'d, R, A, S, T> Conn<'d, R, A, S, T> {
    pub fn send_reason<'w, ID, W, B, K, M>(
        &mut self,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, B, K, M>,
        driver: &mut dope::core::driver::Context<'_, 'd>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        B: data::raw::Payload<'d> + From<sark_core::manifold::Content<'d>> + 'd,
        K: Copy + Default + 'd,
        M: exec::Mode,
    {
        let Some(reason) = self.deferred_action else { return ControlFlow::Continue(()); };
        self.deferred = Connection::Close;
        let failure = 'write: {
            if reason.is_empty() { break 'write None; }
            let body = sark_core::manifold::Content::Left(
                sark_core::manifold::Bytes::Fixed(reason),
            ).into();
            let value = match write::body::prepare::<B, M::Bound>(body) {
                Ok(value) => value,
                Err(error) => {
                    let (value, cause) = error.into_parts();
                    drop(value);
                    break 'write Some(cause);
                }
            };
            let mut pending = MaybeUninit::uninit();
            let value = slot::Vacant::new(&mut pending).insert((value, K::default()));
            match ctx.admit(value, driver) {
                Ok(()) => None,
                Err(error) => {
                    let (value, cause) = error.into_parts();
                    drop(value);
                    match cause {
                        write::body::Error::Deferred(_) => return ControlFlow::Break(()),
                        write::body::Error::Closed => None,
                        write::body::Error::Rejected(cause) =>
                            Some(write::body::Failure::Capacity(cause)),
                        write::body::Error::Unavailable(cause) =>
                            Some(write::body::Failure::Reserve(cause)),
                    }
                }
            }
        };
        self.deferred_action = None;
        match failure {
            Some(cause) => ctx.reject_write(cause),
            None => ctx.close_after(),
        }
        ControlFlow::Break(())
    }
}

impl<'d, R, A, S, D: sark_core::duplex::Session<'d>>
    Conn<'d, R, A, S, switch::Enabled<sark_core::duplex::machine::Machine<'d, D>>>
{
    pub fn is_blocked(&self) -> bool {
        use sark_core::duplex::machine;
        match self.transitions.raw() {
            Ok(raw) => raw.hold() == machine::Hold::Held
                || matches!(raw.access(), machine::Access::Blocked),
            Err(switch::Mode::Http) => false,
            Err(switch::Mode::Switching(_)) => true,
        }
    }

    pub fn close_gate(&self) -> dope::manifold::network::connection::slot::types::CloseGate
    where R: Request, A: Activity {
        use dope::manifold::network::connection::slot::types::CloseGate;
        use sark_core::duplex::machine;
        if self.discard_remaining != 0 || self.has_work() { return CloseGate::Deferred; }
        match self.transitions.raw() {
            Ok(raw) if raw.progress() == machine::Progress::Finished => CloseGate::Immediate,
            Err(switch::Mode::Http) => CloseGate::Immediate,
            Ok(_) | Err(switch::Mode::Switching(_)) => CloseGate::Deferred,
        }
    }

    pub fn receive_handoff<'w, W>(
        &mut self,
        input: o3::buffer::hold::scope::Input<'_, 'd,
            wire::receive::Chunk<'w, 'd, W, wire::receive::mode::Disabled>>,
        range: std::ops::Range<usize>,
    ) -> dope::manifold::app::receive::Outcome
    where
        'd: 'w,
        W: wire::Spec + 'w + 'd,
    {
        use dope::manifold::app::receive::{Failure, Outcome};
        use sark_core::duplex::machine;
        let input = match input.try_plan(range) {
            Ok(input) => input,
            Err(error) => return Outcome::Failed(Failure::Hold(hold::Error::Range(error))),
        };
        let raw = match self.transitions.staged_mut() {
            Ok(raw) => raw,
            Err(switch::Mode::Http | switch::Mode::Raw(_)) => return Outcome::CloseAfter,
        };
        let slot = match raw.input() {
            machine::Access::Vacant(slot) => slot,
            machine::Access::Blocked => return Outcome::CloseAfter,
        };
        let shared: o3::buffer::resident::Shared<'d> =
            match input.bind(hold::Policy::share()).try_into() {
                Ok(shared) => shared,
                Err(error) => return Outcome::Failed(Failure::Hold(error)),
            };
        slot.commit(o3::buffer::segments::Shape::from(shared));
        Outcome::Continue
    }

    pub fn receive_raw<'w, ID, W, B, K, M>(
        &mut self,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, B, K, M>,
        head: &wire::receive::scoped::Head<'_, 'w, 'd, W>,
        driver: &mut dope::core::driver::Context<'_, 'd>,
        scratch: &mut Vec<u8>,
    ) -> dope::manifold::app::receive::Outcome
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        B: data::raw::Payload<'d> + From<sark_core::manifold::Content<'d>>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
    {
        use dope::manifold::app::receive::{Failure, Outcome};
        use sark_core::duplex::machine;
        let raw = match self.transitions.raw_mut() {
            Ok(raw) => raw,
            Err(switch::Mode::Http | switch::Mode::Switching(_)) => return Outcome::CloseAfter,
        };
        if matches!(raw.hold(), machine::Hold::Held) {
            return Outcome::CloseAfter;
        }
        let slot = match raw.input() {
            machine::Access::Vacant(slot) => slot,
            machine::Access::Blocked => return Outcome::Failed(Failure::Contract),
        };
        let shared: o3::buffer::resident::Shared<'d> =
            match head.input().defer_all().bind(hold::Policy::share()).try_into() {
                Ok(shared) => shared,
                Err(error) => return Outcome::Failed(Failure::Hold(error)),
            };
        slot.commit(o3::buffer::segments::Shape::from(shared));
        self.raw_flush(ctx, driver, scratch)
    }

    pub fn raw_flush<'w, ID, W, B, K, M>(
        &mut self,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, B, K, M>,
        driver: &mut dope::core::driver::Context<'_, 'd>,
        scratch: &mut Vec<u8>,
    ) -> dope::manifold::app::receive::Outcome
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        B: data::raw::Payload<'d> + From<sark_core::manifold::Content<'d>>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
    {
        use dope::manifold::app::receive::Outcome;
        use sark_core::{duplex::machine, manifold::{Bytes, Content}};
        let raw = match self.transitions.raw_mut() {
            Ok(raw) => raw,
            Err(switch::Mode::Http | switch::Mode::Switching(_)) => return Outcome::CloseAfter,
        };
        match raw.progress() {
            machine::Progress::Idle | machine::Progress::Finished => return Outcome::Continue,
            machine::Progress::Turn => {}
        }
        let raw = match raw.prepare_output(scratch) {
            ControlFlow::Continue(raw) => raw,
            ControlFlow::Break(result) => return match result {
                Ok(machine::After::Idle) => Outcome::Continue,
                Ok(machine::After::Turn) => {
                    ctx.wake_target().wake();
                    Outcome::Continue
                }
                Ok(machine::After::Finished)
                | Err(machine::Violation::OutputAfterFinish | machine::Violation::PrefixPending) => {
                    ctx.close_after();
                    Outcome::CloseAfter
                }
            },
        };
        let cause = 'admit: {
            let mut native_slot = MaybeUninit::uninit();
            let mut native = match ctx.try_output(driver, &mut native_slot) {
                Ok(native) => native,
                Err(write::error::Admission::Deferred(_)) => return Outcome::Continue,
                Err(write::error::Admission::Closed) => return Outcome::CloseAfter,
                Err(write::error::Admission::Rejected(cause)) => break 'admit cause,
            };
            let (result, after) = {
                let mut writer = native.get_mut().header();
                match raw.prepare(writer.stage(), scratch) {
                    Ok(None) => {
                        drop(writer);
                        Output::finish(native, write::End::Open);
                        (Ok(()), machine::After::Idle)
                    }
                    Err(machine::Violation::OutputAfterFinish | machine::Violation::PrefixPending) => {
                        drop(writer);
                        Output::finish(native, write::End::Close);
                        (Ok(()), machine::After::Idle)
                    }
                    Ok(Some(emission)) => {
                        let (payload, end) = emission.into_parts();
                        let end = match end {
                            machine::End::Open => write::End::Open,
                            machine::End::FinishOutput => write::End::Shutdown,
                            machine::End::FinishSession => write::End::Close,
                        };
                        match payload {
                            machine::Payload::Present { output, permit } => {
                                let output = match output {
                                    o3::buffer::segments::Nonempty::One(owner) =>
                                        Content::Left(Bytes::Retained(owner.into_storage())),
                                    o3::buffer::segments::Nonempty::Many(owners) =>
                                        Content::Right(owners.into()),
                                };
                                let tag = K::default();
                                let after = permit.commit();
                                drop(writer);
                                let native = Output::stage(native, output.into());
                                (Output::try_publish(native, tag, end), after)
                            }
                            machine::Payload::Vacant(permit) => {
                                let after = permit.commit();
                                drop(writer);
                                Output::finish(native, end);
                                (Ok(()), after)
                            }
                        }
                    }
                }
            };
            if let Err(cause) = result {
                ctx.reject_write(cause);
                return Outcome::CloseAfter;
            }
            return match after {
                machine::After::Idle | machine::After::Finished => Outcome::Continue,
                machine::After::Turn => {
                    ctx.wake_target().wake();
                    Outcome::Continue
                }
            };
        };
        ctx.reject_write(write::body::Failure::Capacity(cause));
        Outcome::CloseAfter
    }

    pub fn finish_input<'w, ID, W, B, K, M>(
        &mut self,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, B, K, M>,
        driver: &mut dope::core::driver::Context<'_, 'd>,
        scratch: &mut Vec<u8>,
    ) -> dope::manifold::network::listener::handler::Drain
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        B: data::raw::Payload<'d> + From<sark_core::manifold::Content<'d>>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
    {
        use dope::manifold::{
            app::receive::Outcome,
            network::{connection::egress::Pending, listener::handler::Drain},
        };
        use sark_core::duplex::machine;
        let raw = match self.transitions.raw_mut() {
            Ok(raw) => raw,
            Err(switch::Mode::Http | switch::Mode::Switching(_)) => return Drain::Complete,
        };
        match raw.finish(()) {
            Ok((finish, ())) => finish.commit(),
            Err((machine::FinishError::Finished, ())) => {}
            Err((machine::FinishError::Closed, ())) => return Drain::Complete,
        }
        match self.raw_flush(ctx, driver, scratch) {
            Outcome::Continue => {}
            Outcome::CloseAfter | Outcome::Failed(_) => return Drain::Complete,
        }
        let hold = match self.transitions.raw() {
            Ok(raw) => raw.hold(),
            Err(switch::Mode::Http | switch::Mode::Switching(_)) => machine::Hold::Released,
        };
        match hold {
            machine::Hold::Held => Drain::Pending,
            machine::Hold::Released => match ctx.pending_output() {
                Pending::Present => Drain::Pending,
                Pending::Absent => Drain::Complete,
            },
        }
    }

    pub fn drained<'w, ID, W>(
        &mut self,
        ctx: &mut conn::Drained<'_, 'w, 'd, ID, W>,
    ) -> dope::manifold::network::listener::handler::PostDrain
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
    {
        use dope::manifold::network::listener::handler::PostDrain;
        use sark_core::duplex::machine;
        let progress = if let Some(raw) = self.transitions.commit() {
            if let Some(tail) = mem::take(&mut self.recv).into_shared() {
                match raw.input() {
                    machine::Access::Vacant(slot) => slot.commit(
                        o3::buffer::segments::Shape::from(
                            o3::buffer::resident::Shared::from(tail),
                        ),
                    ),
                    machine::Access::Blocked => {
                        ctx.close_after();
                        return PostDrain::Idle;
                    }
                }
            }
            raw.progress()
        } else {
            match self.transitions.raw() {
                Ok(raw) => raw.progress(),
                Err(switch::Mode::Http | switch::Mode::Switching(_)) => return PostDrain::Idle,
            }
        };
        match progress {
            machine::Progress::Turn => PostDrain::Activate,
            machine::Progress::Idle | machine::Progress::Finished => PostDrain::Idle,
        }
    }
}

pub enum Finish<N, U, O> {
    Idle(N),
    Flush(N),
    Interim(N),
    Stream(N),
    Owned(U),
    Observed(O),
}

pub type Empty<'out, 'a, 'w, 'io, 'd, ID, W, B, K, M> = slot::Occupied<'out,
    Output<'a, 'w, 'io, 'd, ID, W, B, K, M,
        reserve::Capacity<HEADER_CAPACITY>, <M as exec::Mode>::Bound, MaybeUninit<Charge>, false>>;

pub type Full<'out, 'a, 'w, 'io, 'd, ID, W, B, K, M, C = MaybeUninit<Charge>> = slot::Occupied<'out,
    Output<'a, 'w, 'io, 'd, ID, W, B, K, M,
        reserve::Capacity<HEADER_CAPACITY>, <M as exec::Mode>::Bound, C, true>>;

pub struct Turn<'a, 'input, 'd, R, A, S, T: Engine, C> {
    pub request: &'a mut R,
    pub framing: &'a mut Framing,
    pub payload: &'a mut crate::wire::body::ingress::Ingress<'d>,
    pub discard_remaining: &'a mut usize,
    pub deferred_action: &'a mut Option<fixed::Body<'d>>,
    pub transitions: &'a mut T,
    pub session: &'a mut S,
    pub active: &'a mut A,
    pub rest: crate::Input<'input>,
    pub capture: C,
    pub connection: Connection,
    pub handoff: Result<Option<T::Staged>, pump::Reject>,
    pub remaining: u32,
    pub checkpoint: usize,
    pub minimum: usize,
    pub head_progress: Head,
    pub body_progress: Body,
}

pub trait Dispatch<'d, ID, W, L>
where
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
{
    type Request: Request;
    type Activity: Activity;
    type Switch: Engine;
    type Egress: data::raw::Payload<'d> + From<sark_core::manifold::Content<'d>> + 'd;
    type Mode: exec::Mode;

    fn dispatch<'input, 'out, 'a, 'w, 'io>(
        self: std::pin::Pin<&mut Self>,
        turn: &mut Turn<'_, 'input, 'd,
            Self::Request, Self::Activity, L::Session, Self::Switch, L::Response>,
        lifecycle: &mut L,
        clock: &crate::server::date::Clock,
        id: conn::Id<'d, ID>,
        native: Empty<'out, 'a, 'w, 'io, 'd, ID, W, Self::Egress, L::TransportTag, Self::Mode>,
    ) -> ControlFlow<
        Finish<
            Empty<'out, 'a, 'w, 'io, 'd, ID, W, Self::Egress, L::TransportTag, Self::Mode>,
            Full<'out, 'a, 'w, 'io, 'd, ID, W, Self::Egress, L::TransportTag, Self::Mode>,
            Full<'out, 'a, 'w, 'io, 'd, ID, W, Self::Egress, L::TransportTag, Self::Mode, Charge>,
        >,
        Empty<'out, 'a, 'w, 'io, 'd, ID, W, Self::Egress, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w;

    fn poll<const ACTIVATE: bool>(
        self: std::pin::Pin<&mut Self>,
        connection: &mut Conn<'d,
            Self::Request, Self::Activity, L::Session, Self::Switch>,
        lifecycle: &mut L,
        clock: &crate::server::date::Clock,
        ctx: &mut conn::Ctx<'_, '_, 'd, ID, W,
            Self::Egress, L::TransportTag, Self::Mode>,
        driver: &mut dope::core::driver::Context<'_, 'd>,
        poll_future: bool,
    ) -> ControlFlow<()>;

    fn cancel(
        self: std::pin::Pin<&mut Self>,
        connection: &mut Conn<'d,
            Self::Request, Self::Activity, L::Session, Self::Switch>,
        lifecycle: &mut L,
        id: conn::Id<'d, ID>,
    );
}

impl<'d, R: Request, A: Activity, S, T: Engine> Conn<'d, R, A, S, T> {
    pub fn close<ID, W, L, D>(
        &mut self,
        application: std::pin::Pin<&mut D>,
        lifecycle: &mut L,
        id: conn::Id<'d, ID>,
    )
    where
        ID: Identity,
        W: wire::Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
    {
        application.cancel(self, lifecycle, id);
        self.recv = Default::default();
        self.discard_remaining = 0;
        self.framing.finish(&mut self.payload);
        self.deferred_action = None;
        self.deferred = Connection::KeepAlive;
    }

    pub fn activate<'w, ID, W, L, D>(
        &mut self,
        application: std::pin::Pin<&mut D>,
        lifecycle: &mut L,
        clock: &crate::server::date::Clock,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W,
            D::Egress, L::TransportTag, D::Mode>,
        driver: &mut dope::core::driver::Context<'_, 'd>,
        poll_future: bool,
    )
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
    {
        if !self.active.is_active()
            || (!poll_future && ctx.pending_output() ==
                dope::manifold::network::connection::egress::Pending::Present)
        {
            return;
        }
        let _ = application.poll::<true>(
            self, lifecycle, clock, ctx, driver, poll_future,
        );
    }

    pub fn send<'w, ID, W, L, D>(
        &mut self,
        mut application: std::pin::Pin<&mut D>,
        lifecycle: &mut L,
        clock: &crate::server::date::Clock,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W,
            D::Egress, L::TransportTag, D::Mode>,
        driver: &mut dope::core::driver::Context<'_, 'd>,
        poll_future: bool,
    ) -> Progress
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        if self.active.is_active() && application.as_mut().poll::<false>(
            self, lifecycle, clock, ctx, driver, poll_future,
        ).is_break() {
            return Progress::default();
        }
        if matches!(self.transitions.mode(), switch::Mode::Switching(_))
            || self.send_reason(ctx, driver).is_break()
            || !self.can_resume() || self.deferred != Connection::KeepAlive
        {
            return Progress::default();
        }
        let mut tail = pump::Tail::Empty;
        let (flow, progress) = self.run(
            application.as_mut(), lifecycle, clock, ctx, &[], driver, &mut tail,
        );
        let poll_future = match flow {
            Flow::Continue => poll_future,
            Flow::Admitted => true,
            Flow::Closed => return progress,
        };
        self.activate(application, lifecycle, clock, ctx, driver, poll_future);
        progress
    }

    pub fn receive<'w, ID, W, L, D>(
        &mut self,
        mut application: std::pin::Pin<&mut D>,
        lifecycle: &mut L,
        clock: &crate::server::date::Clock,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W,
            D::Egress, L::TransportTag, D::Mode>,
        fresh: &[u8],
        driver: &mut dope::core::driver::Context<'_, 'd>,
        tail: &mut pump::Tail<T::Staged>,
    ) -> Flow
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: crate::server::deadline::Mode<'d, ID, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        let id = ctx.id();
        let now = lifecycle.begin(driver.driver_ref().clock().now());
        let (flow, progress) = self.run(
            application.as_mut(), lifecycle, clock, ctx, fresh, driver, tail,
        );
        if matches!(flow, Flow::Admitted) {
            self.activate(application, lifecycle, clock, ctx, driver, true);
        }
        let root = lifecycle.finish(id, now, progress.head(), progress.body());
        match (flow, root.try_apply(ctx, now)) {
            (Flow::Closed, _) => Flow::Closed,
            (flow, Ok(())) => flow,
            (_, Err(error)) => {
                ctx.reject_deadline(error);
                Flow::Closed
            }
        }
    }

    pub fn run<'w, ID, W, L, D>(
        &mut self,
        mut application: std::pin::Pin<&mut D>,
        lifecycle: &mut L,
        clock: &crate::server::date::Clock,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W,
            D::Egress, L::TransportTag, D::Mode>,
        mut fresh: &[u8],
        driver: &mut dope::core::driver::Context<'_, 'd>,
        tail: &mut pump::Tail<T::Staged>,
    ) -> (Flow, Progress)
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        *tail = pump::Tail::Empty;
        'preflight: {
            let settled = 'prepare: {
                match self.transitions.mode() {
                    switch::Mode::Switching(kind) => break 'prepare
                        recv::append(&mut self.recv, pump::Operation::Switch(kind), fresh),
                    switch::Mode::Raw(kind) => break 'prepare Err(pump::Reject::Raw(kind)),
                    switch::Mode::Http => {}
                }
                if self.active.is_active() {
                    break 'prepare recv::append(&mut self.recv, pump::Operation::Task, fresh);
                }
                if matches!(self.deferred, Connection::Close) || self.deferred_action.is_some() {
                    self.discard_remaining -= fresh.len().min(self.discard_remaining);
                    return (Flow::Continue, Progress::default());
                }
                if self.discard_remaining != 0 {
                    let take = fresh.len().min(self.discard_remaining);
                    let (_, rest) = fresh.split_at(take);
                    match recv::append(&mut self.recv, pump::Operation::Append, rest) {
                        Ok(()) => {
                            self.discard_remaining -= take;
                            if !rest.is_empty() {
                                fresh = &[];
                                break 'preflight;
                            }
                            let progress = if self.discard_remaining == 0 {
                                Progress::new(Head::Ready, Body::None)
                            } else { Progress::default() };
                            return (Flow::Continue, progress);
                        }
                        Err(error) => break 'prepare Err(error),
                    }
                }
                break 'preflight;
            };
            return match settled {
                Ok(()) => (Flow::Continue, Progress::default()),
                Err(error) => {
                    lifecycle.diagnostic(&Failure::Pump(error));
                    ctx.close_after();
                    (Flow::Closed, Progress::default())
                }
            };
        }
        let id = ctx.id();
        let cause = 'admit: {
            let mut native_slot = MaybeUninit::uninit();
            let mut native = match ctx.try_output(driver, &mut native_slot) {
                Ok(native) => native,
                Err(cause) => break 'admit cause,
            };
            let rest = if self.recv.is_empty() {
                crate::Input::Borrowed(fresh)
            } else {
                if let Err(error) = recv::append(&mut self.recv, pump::Operation::Prepare, fresh) {
                    drop(native);
                    ctx.close_after();
                    lifecycle.diagnostic(&Failure::Pump(error));
                    return (Flow::Closed, Progress::default());
                }
                crate::Input::Buffered(o3::buffer::View::new(&self.recv))
            };
            let extent = rest.as_slice().len();
            let minimum = native.remaining().min(1024);
            let mut turn = Turn {
                request: &mut self.request,
                framing: &mut self.framing,
                payload: &mut self.payload,
                discard_remaining: &mut self.discard_remaining,
                deferred_action: &mut self.deferred_action,
                transitions: &mut self.transitions,
                session: &mut self.session,
                active: &mut self.active,
                rest,
                capture: L::Response::default(),
                connection: self.deferred,
                handoff: Ok(None),
                remaining: 32,
                checkpoint: 0,
                minimum,
                head_progress: Head::Unchanged,
                body_progress: Body::None,
            };
            let finish = loop {
                if turn.remaining == 0 || native.remaining() < minimum
                    || matches!(turn.connection, Connection::Close)
                    || (turn.rest.as_slice().is_empty() && !turn.request.has_work())
                {
                    break Finish::Idle(native);
                }
                turn.remaining -= 1;
                turn.head_progress = Head::Ready;
                turn.checkpoint = native.len();
                match application.as_mut().dispatch(&mut turn, lifecycle, clock, id, native) {
                    ControlFlow::Continue(next) => native = next,
                    ControlFlow::Break(finish) => break finish,
                }
            };
            let Turn {
                request, framing, payload: _, discard_remaining, deferred_action,
                transitions: _, session, active, rest, capture: _capture, mut connection,
                handoff, remaining: _, checkpoint, minimum: _, mut head_progress, body_progress,
            } = turn;
            if *discard_remaining != 0
                || (request.has_body() && !matches!(*framing, Framing::Empty(_)))
            {
                head_progress = Head::Body;
            }
            let handoff = match handoff {
                Ok(handoff) => handoff,
                Err(error) => {
                    let native = {
                        let finish = finish;
                        match finish {
                            Finish::Idle(native) | Finish::Flush(native)
                            | Finish::Interim(native) | Finish::Stream(native) => native,
                            Finish::Owned(native) => Output::clear(native),
                            Finish::Observed(native) => Output::clear(native),
                        }
                    };
                    self.recv = recv::Buffer::default();
                    self.deferred = connection;
                    drop(native);
                    ctx.close_after();
                    lifecycle.diagnostic(&Failure::Pump(error));
                    return (Flow::Closed, Progress::default());
                }
            };
            *tail = match (rest, handoff) {
                (_, None) if matches!(connection, Connection::Close) || deferred_action.is_some() => {
                    self.recv = recv::Buffer::default();
                    pump::Tail::Empty
                }
                (crate::Input::Buffered(view), _) => {
                    if view.is_empty() {
                        self.recv = recv::Buffer::new();
                    } else {
                        let used = extent - view.len();
                        self.recv.consume_max(used);
                    }
                    pump::Tail::Empty
                }
                (crate::Input::Borrowed(bytes), Some(staged)) if !bytes.is_empty() =>
                    pump::Tail::Handoff {
                        staged,
                        range: fresh.len() - bytes.len()..fresh.len(),
                    },
                (crate::Input::Borrowed(_), Some(_)) => pump::Tail::Empty,
                (crate::Input::Borrowed(bytes), None) => {
                    if let Some(len) = std::num::NonZero::new(bytes.len()) {
                        match recv::Buffer::try_copy(bytes, len) {
                            Ok(buffer) => self.recv = buffer,
                            Err(cause) => {
                                let error = recv::reject(pump::Operation::Append, cause);
                                let native = {
                                    let finish = finish;
                                    match finish {
                                        Finish::Idle(native) | Finish::Flush(native)
                                        | Finish::Interim(native) | Finish::Stream(native) => native,
                                        Finish::Owned(native) => Output::clear(native),
                                        Finish::Observed(native) => Output::clear(native),
                                    }
                                };
                                drop(native);
                                ctx.close_after();
                                lifecycle.diagnostic(&Failure::Pump(error));
                                return (Flow::Closed, Progress::default());
                            }
                        }
                    }
                    pump::Tail::Empty
                }
            };
            self.deferred = connection;
            let result = 'published: {
                let flow = 'idle: {
                    let finish = finish;
                    break 'published match finish {
                        Finish::Idle(native) => {
                            if let Some(reason) = *deferred_action {
                                if native.is_empty() {
                                    *deferred_action = None;
                                    self.deferred = Connection::Close;
                                    connection = Connection::Close;
                                    if reason.is_empty() {
                                        Output::finish(native, connection.into());
                                        Ok(Flow::Continue)
                                    } else {
                                        let native = Output::stage(native, sark_core::manifold::Content::Left(
                                            sark_core::manifold::Bytes::Fixed(reason)).into());
                                        publish(native, lifecycle, session, id, connection).map(|()| Flow::Continue)
                                    }
                                } else {
                                    Output::finish(native, connection.into());
                                    Ok(Flow::Continue)
                                }
                            } else {
                                let flow = if active.is_active() {
                                    connection = Connection::KeepAlive;
                                    Flow::Admitted
                                } else { Flow::Continue };
                                Output::finish(native, connection.into());
                                break 'idle flow;
                            }
                        }
                        Finish::Flush(native) => {
                            Output::finish(native, connection.into());
                            Ok(Flow::Continue)
                        }
                        Finish::Stream(native) => {
                            let flow = if deferred_action.is_none() {
                                connection = Connection::KeepAlive;
                                Flow::Admitted
                            } else { Flow::Continue };
                            Output::finish(native, connection.into());
                            Ok(flow)
                        }
                        Finish::Interim(native) => {
                            let reason = if let Some(reason) = *deferred_action && native.is_empty() {
                                *deferred_action = None;
                                self.deferred = Connection::Close;
                                connection = Connection::Close;
                                reason
                            } else { crate::CONTINUE_100 };
                            if reason.is_empty() {
                                Output::finish(native, connection.into());
                                Ok(Flow::Continue)
                            } else {
                                let native = Output::stage(native, sark_core::manifold::Content::Left(
                                    sark_core::manifold::Bytes::Fixed(reason)).into());
                                publish(native, lifecycle, session, id, connection).map(|()| Flow::Continue)
                            }
                        }
                        Finish::Owned(native) =>
                            publish(native, lifecycle, session, id, connection).map(|()| Flow::Continue),
                        Finish::Observed(native) =>
                            publish(native, lifecycle, session, id, connection).map(|()| Flow::Continue),
                    };
                };
                if request.has_work() && checkpoint == 0 { ctx.wake_target().wake(); }
                Ok(flow)
            };
            let flow = match result {
                Ok(flow) => flow,
                Err(cause) => {
                    ctx.reject_write(cause);
                    *tail = pump::Tail::Empty;
                    return (Flow::Closed, Progress::default());
                }
            };
            if let Some(prefix) = wire::receive::discard::Prefix::try_new(*discard_remaining)
                && matches!(ctx.try_discard(prefix), wire::receive::discard::Start::Started)
            { *discard_remaining = 0; }
            return (flow, Progress::new(head_progress, body_progress));
        };
        match cause {
            write::error::Admission::Deferred(_) => {
                let body = self.request.has_body() && !matches!(self.framing, Framing::Empty(_));
                let progress = match (fresh.is_empty(), body) {
                    (false, true) => Progress::new(Head::Body, Body::Progress),
                    (false, false) => Progress::new(Head::Pending, Body::None),
                    (true, false) if !self.recv.is_empty() => Progress::new(Head::Pending, Body::None),
                    (true, _) => Progress::default(),
                };
                return match recv::append(&mut self.recv, pump::Operation::Append, fresh) {
                    Ok(()) => (Flow::Continue, progress),
                    Err(error) => {
                        lifecycle.diagnostic(&Failure::Pump(error));
                        ctx.close_after();
                        (Flow::Closed, Progress::new(progress.head(), Body::None))
                    }
                };
            }
            write::error::Admission::Closed =>
                return (Flow::Closed, Progress::default()),
            write::error::Admission::Rejected(cause) => {
                ctx.reject_write(write::body::Failure::Capacity(cause));
                return (Flow::Closed, Progress::default());
            }
        }
    }
}
