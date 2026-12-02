use super::{Conn, Flow};
use crate::{
    pump,
    server::deadline::{Body, Head, Progress},
    switch::{self, Engine},
    wire::{Failure, head::Connection, parsing, recv},
};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        connection::egress::{exec, reserve},
        listener::conn::{
            self,
            write::{self, HEADER_CAPACITY, Measurement, Output},
        },
        wire,
    },
    net::link::egress::{Charge, data},
};
use o3::{
    buffer::{hold, resident::bound, write::consume::Consume as _},
    mem::slot,
};
use sark_core::life::{
    self, exchange,
    response::{Capture, Record},
    sequence,
};
use sark_http::payload::fixed;
use std::{mem, mem::MaybeUninit, ops::ControlFlow};

pub fn opened<'d, ID: Identity, L: sequence::Mode<conn::Id<'d, ID>>>(
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
) -> dope::manifold::app::receive::Outcome {
    lifecycle.observe(life::Event::SessionOpened(id));
    lifecycle.observe(life::Event::SessionEstablished(id));
    dope::manifold::app::receive::Outcome::Continue
}

pub fn discarded<'w, 'd: 'w, ID, W, B, K, M, L>(
    lifecycle: &mut L,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, B, K, M>,
    driver: &mut dope::core::driver::Local<'d>,
) where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy + Default + 'd,
    M: exec::Mode,
    L: crate::server::deadline::Mode<'d, ID>,
{
    let id = ctx.id();
    let now = lifecycle.begin(driver.driver_ref().clock().now());
    let deadline = lifecycle.finish(id, now, Head::Ready, Body::None);
    if let Err(cause) = deadline.try_apply(ctx, now) {
        ctx.reject_deadline(cause);
    }
}

pub fn timeout<'d, ID: Identity, L: crate::server::deadline::Mode<'d, ID>>(
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    driver: &mut dope::core::driver::Local<'d>,
) -> dope::manifold::network::listener::handler::Timeout<'d> {
    let now = driver.driver_ref().clock().now();
    lifecycle.timeout(id, now).resolve(lifecycle, now)
}

pub fn released<'d, ID, B, L>(
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    body: slot::Occupied<'_, B>,
    tag: L::TransportTag,
    disposition: dope::manifold::network::listener::handler::Disposition,
) where
    ID: Identity,
    L: sequence::Mode<conn::Id<'d, ID>>,
{
    drop(body);
    if let Some((exchange, charge)) = lifecycle.transport(id, tag) {
        let disposition = match disposition {
            dope::manifold::network::listener::handler::Disposition::Sent => {
                sark_http::owner::cause::Transport::Sent
            }
            dope::manifold::network::listener::handler::Disposition::Closed => {
                sark_http::owner::cause::Transport::Closed
            }
        };
        lifecycle.release(exchange, charge, disposition);
    }
}

pub type Completion = Result<Result<Flow, write::body::Failure>, pump::Reject>;

pub trait Request {
    fn has_input(&self) -> bool;
    fn has_work(&self) -> bool;
    fn pending_line(&mut self, source: recv::Buffer);
    fn clear(&mut self);
}

pub trait Activity<K = core::convert::Infallible>: Default {
    type Key;

    fn key(&self) -> Option<&Self::Key>;
    fn park(&mut self, key: K);

    fn is_active(&self) -> bool {
        self.key().is_some()
    }
}

#[derive(Default)]
#[repr(u8)]
pub enum Active<I, P> {
    #[default]
    Idle = 0,
    Task {
        key: I,
    },
    Pending {
        key: I,
        value: P,
    },
}

impl<I, P> Activity for Active<I, P> {
    type Key = I;

    fn key(&self) -> Option<&I> {
        match self {
            Self::Idle => None,
            Self::Task { key } | Self::Pending { key, .. } => Some(key),
        }
    }

    fn park(&mut self, never: core::convert::Infallible) {
        match never {}
    }
}

impl Activity for () {
    type Key = core::convert::Infallible;

    fn key(&self) -> Option<&Self::Key> {
        None
    }

    fn park(&mut self, never: core::convert::Infallible) {
        match never {}
    }
}

impl<I> Activity for Option<I> {
    type Key = I;

    fn key(&self) -> Option<&I> {
        self.as_ref()
    }

    fn park(&mut self, never: core::convert::Infallible) {
        match never {}
    }
}

impl<'s, 'd, D, P> Activity<dope::core::executor::task::storage::fixed::Id<'s, 'd, D>>
    for Active<dope::core::executor::task::storage::fixed::Id<'s, 'd, D>, P>
{
    type Key = dope::core::executor::task::storage::fixed::Id<'s, 'd, D>;

    fn key(&self) -> Option<&Self::Key> {
        <Self as Activity>::key(self)
    }

    fn park(&mut self, key: Self::Key) {
        *self = Self::Task { key };
    }
}

impl<'s, 'd, D> Activity<dope::core::executor::task::storage::fixed::Id<'s, 'd, D>>
    for Option<dope::core::executor::task::storage::fixed::Id<'s, 'd, D>>
{
    type Key = dope::core::executor::task::storage::fixed::Id<'s, 'd, D>;

    fn key(&self) -> Option<&Self::Key> {
        self.as_ref()
    }

    fn park(&mut self, key: Self::Key) {
        *self = Some(key);
    }
}

pub fn reject<'d, C: Copy, L: sequence::Mode<C>, const HEAD: bool>(
    lifecycle: &mut L,
    exchange: exchange::Id<C, u64>,
    reason: parsing::Rejection<'d>,
    deferred: &mut Option<fixed::Body<'d>>,
) {
    if HEAD {
        lifecycle.reject(exchange);
    } else {
        exchange.retire(lifecycle, life::Outcome::Rejected);
    }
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
                exchange,
                read: copy.read,
                written: copy.written,
                cause: copy.cause,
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
    let Some(record) =
        <L::Response as Capture<sark_http::payload::response::dispatch::Sync>>::record(capture)
    else {
        return;
    };
    let written = copied(lifecycle, exchange, mem::take(record));
    lifecycle.commit_link(
        session,
        exchange,
        written,
        hold::Charge::default(),
        hold::Charge::default(),
    );
}

pub fn commit_fixed<C: Copy, L: sequence::Mode<C>>(
    lifecycle: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<C, u64>,
    capture: &mut L::Response,
    body: &fixed::Body<'_>,
) {
    let Some(record) =
        <L::Response as Capture<sark_http::payload::response::dispatch::Sync>>::record(capture)
    else {
        return;
    };
    copied(lifecycle, exchange, mem::take(record));
    lifecycle.commit_link(
        session,
        exchange,
        body.len(),
        hold::Charge::default(),
        hold::Charge::default(),
    );
}

pub(super) fn publish<'a, 'w, 'd: 'a + 'w, ID, W, B, K, M, G, S, L>(
    native: slot::Occupied<
        '_,
        Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G, S, true>,
    >,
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
        if let Some(tag) = sent
            && let Some((exchange, charge)) = lifecycle.transport(id, tag)
        {
            lifecycle.unstage(session, exchange, charge);
        }
        return Err(cause);
    }
    if let Some(tag) = sent
        && let Some((exchange, charge)) = lifecycle.transport(id, tag)
    {
        lifecycle.accept(session, exchange, charge);
    }
    Ok(())
}

impl<'d, R, A, S, T> Conn<'d, R, A, S, T> {
    pub fn send_reason<'w, ID, W, B, K, M>(
        &mut self,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, sark_core::manifold::Content<'d, B>, K, M>,
        driver: &mut dope::core::driver::Local<'d>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        B: data::raw::Payload<'d> + 'd,
        K: Copy + Default + 'd,
        M: exec::Mode,
    {
        let Some(reason) = self.deferred_action else {
            return ControlFlow::Continue(());
        };
        self.deferred = Connection::Close;
        let failure = 'write: {
            if reason.is_empty() {
                break 'write None;
            }
            let value = match write::body::prepare::<_, M::Bound>(reason.as_slice()) {
                Ok(value) => value,
                Err(error) => {
                    let (_, cause) = error.into_parts();
                    break 'write Some(cause);
                }
            };
            let mut pending = MaybeUninit::uninit();
            let value = slot::raw::Vacant::new(&mut pending).insert((value, K::default()));
            match ctx.admit(value, driver) {
                Ok(()) => None,
                Err(error) => {
                    let (value, cause) = error.into_parts();
                    drop(value);
                    match cause {
                        write::body::Error::Deferred(_) => return ControlFlow::Break(()),
                        write::body::Error::Closed => None,
                        write::body::Error::Rejected(cause) => {
                            Some(write::body::Failure::Capacity(cause))
                        }
                        write::body::Error::Unavailable(cause) => {
                            Some(write::body::Failure::Reserve(cause))
                        }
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

fn receive_raw<'w, 'd, ID, W, B, K, M, D>(
    raw: &mut sark_core::duplex::machine::Machine<'d, D>,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, sark_core::manifold::Content<'d, B>, K, M>,
    head: &wire::receive::scoped::Head<'_, 'w, 'd, W>,
    driver: &mut dope::core::driver::Local<'d>,
    scratch: &mut Vec<u8>,
) -> dope::manifold::app::receive::Outcome
where
    'd: 'w,
    D: sark_core::duplex::Session<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy + Default + 'd,
    M: exec::Mode,
    for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
{
    use dope::manifold::app::receive::{Failure, Outcome};
    use sark_core::duplex::machine;
    if matches!(raw.hold(), machine::Hold::Held) {
        return Outcome::CloseAfter;
    }
    let slot = match raw.input() {
        machine::Access::Vacant(slot) => slot,
        machine::Access::Blocked => return Outcome::Failed(Failure::Contract),
    };
    let input = o3::buffer::View::new(head.input());
    let mut shared = MaybeUninit::<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>::uninit();
    if let Err(error) =
        <wire::receive::Chunk<'w, 'd, W, wire::receive::mode::Disabled> as hold::raw::Retain<'d>>::try_retain(
            input, head.budget(), &mut shared,
        )
    {
        return Outcome::Failed(Failure::Hold(error));
    }
    // SAFETY: Retain initialized this exact place with the unchanged selected extent.
    let shared = unsafe { shared.assume_init() };
    // SAFETY: Head admits this current contiguous view as nonempty; Retain preserves its length.
    slot.commit(o3::buffer::segments::raw::Data::from(unsafe {
        o3::buffer::raw::Source::nonempty(shared)
    }));
    flush_raw(raw, ctx, driver, scratch)
}

fn flush_raw<'w, 'd, ID, W, B, K, M, D>(
    raw: &mut sark_core::duplex::machine::Machine<'d, D>,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, sark_core::manifold::Content<'d, B>, K, M>,
    driver: &mut dope::core::driver::Local<'d>,
    scratch: &mut Vec<u8>,
) -> dope::manifold::app::receive::Outcome
where
    'd: 'w,
    D: sark_core::duplex::Session<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy + Default + 'd,
    M: exec::Mode,
    for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
{
    use dope::manifold::app::receive::Outcome;
    use sark_core::{duplex::machine, manifold::Content};
    match raw.progress() {
        machine::Progress::Idle | machine::Progress::Finished => return Outcome::Continue,
        machine::Progress::Turn => {}
    }
    let raw = match raw.prepare_output(scratch) {
        ControlFlow::Continue(raw) => raw,
        ControlFlow::Break(result) => {
            return match result {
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
            };
        }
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
                Ok(Some(mut emission)) => {
                    let end = match emission.end() {
                        machine::End::Open => write::End::Open,
                        machine::End::FinishOutput => write::End::Shutdown,
                        machine::End::FinishSession => write::End::Close,
                    };
                    match emission.output().take() {
                        None => {
                            let after = emission.commit();
                            drop(writer);
                            Output::finish(native, end);
                            (Ok(()), after)
                        }
                        Some(source) => {
                            let output: sark_core::manifold::Content<'d, B> =
                                Content::Retained(source.into());
                            let tag = K::default();
                            let after = emission.commit();
                            drop(writer);
                            let native = Output::stage(native, output);
                            (Output::try_publish(native, tag, end), after)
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

fn finish_raw<'w, 'd, ID, W, B, K, M, D>(
    raw: &mut sark_core::duplex::machine::Machine<'d, D>,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, sark_core::manifold::Content<'d, B>, K, M>,
    driver: &mut dope::core::driver::Local<'d>,
    scratch: &mut Vec<u8>,
) -> dope::manifold::network::listener::handler::Drain
where
    'd: 'w,
    D: sark_core::duplex::Session<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy + Default + 'd,
    M: exec::Mode,
    for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
{
    use dope::manifold::{
        app::receive::Outcome,
        network::{connection::egress::Pending, listener::handler::Drain},
    };
    use sark_core::duplex::machine;
    match raw.finish(()) {
        Ok((finish, ())) => finish.commit(),
        Err((machine::FinishError::Finished, ())) => {}
        Err((machine::FinishError::Closed, ())) => return Drain::Complete,
    }
    match flush_raw(raw, ctx, driver, scratch) {
        Outcome::Continue => {}
        Outcome::CloseAfter | Outcome::Failed(_) => return Drain::Complete,
    }
    match raw.hold() {
        machine::Hold::Held => Drain::Pending,
        machine::Hold::Released => match ctx.pending_output() {
            Pending::Present => Drain::Pending,
            Pending::Absent => Drain::Complete,
        },
    }
}

fn activate_raw<'w, 'd: 'w, ID, W, B, K, M, D>(
    raw: &mut sark_core::duplex::machine::Machine<'d, D>,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, sark_core::manifold::Content<'d, B>, K, M>,
    driver: &mut dope::core::driver::Local<'d>,
    scratch: &mut Vec<u8>,
) where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy + Default + 'd,
    M: exec::Mode,
    D: sark_core::duplex::Session<'d>,
    for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
{
    use dope::manifold::app::receive::Outcome;
    if ctx.is_closing() {
        finish_raw(raw, ctx, driver, scratch);
    } else {
        match flush_raw(raw, ctx, driver, scratch) {
            Outcome::Continue => {}
            Outcome::CloseAfter | Outcome::Failed(_) => ctx.close_after(),
        }
    }
}

impl<'d, R, A, S, T: Engine<'d>> Conn<'d, R, A, S, T> {
    pub fn is_blocked(&self) -> bool {
        use sark_core::duplex::machine;
        match self.transitions.raw() {
            Ok(raw) => {
                raw.hold() == machine::Hold::Held
                    || matches!(raw.access(), machine::Access::Blocked)
            }
            Err(switch::Mode::Http) => false,
            Err(switch::Mode::Switching(_)) => true,
        }
    }

    pub fn close_gate(&self) -> dope::manifold::network::connection::slot::types::CloseGate
    where
        R: Request,
        A: Activity,
    {
        use dope::manifold::network::connection::slot::types::CloseGate;
        use sark_core::duplex::machine;
        if self.discard_remaining != 0 || self.has_work() {
            return CloseGate::Deferred;
        }
        match self.transitions.raw() {
            Ok(raw) if raw.progress() == machine::Progress::Finished => CloseGate::Immediate,
            Err(switch::Mode::Http) => CloseGate::Immediate,
            Ok(_) | Err(switch::Mode::Switching(_)) => CloseGate::Deferred,
        }
    }

    pub fn receive_handoff<'w, W>(
        &mut self,
        source: &wire::receive::Chunk<'w, 'd, W, wire::receive::mode::Disabled>,
        budget: &o3::buffer::resident::Budget<'d>,
        range: std::ops::Range<usize>,
    ) -> dope::manifold::app::receive::Outcome
    where
        'd: 'w,
        W: wire::Spec + 'w + 'd,
    {
        use dope::manifold::app::receive::{Failure, Outcome};
        use sark_core::duplex::machine;
        let input = match o3::buffer::View::new(source).try_get(range) {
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
        let choice = hold::Policy::share().can_share(input.len(), &input);
        let mut shared = MaybeUninit::<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>::uninit();
        let retained = if choice {
            <wire::receive::Chunk<'w, 'd, W, wire::receive::mode::Disabled> as hold::raw::Retain<
                'd,
            >>::try_retain(input, budget, &mut shared)
        } else {
            <wire::receive::Chunk<'w, 'd, W, wire::receive::mode::Disabled> as hold::raw::Retain<
                'd,
            >>::try_copy(input, budget, &mut shared)
        };
        if let Err(error) = retained {
            return Outcome::Failed(Failure::Hold(error));
        }
        // SAFETY: the selected retention operation initialized this exact original place.
        let shared = unsafe { shared.assume_init() };
        if choice {
            // SAFETY: this exact share policy selects retention iff the selected range is nonempty.
            slot.commit(o3::buffer::segments::raw::Data::from(unsafe {
                o3::buffer::raw::Source::nonempty(shared)
            }));
        } else {
            drop(shared);
        }
        Outcome::Continue
    }

    pub fn drains(&self) -> bool {
        !matches!(self.transitions.mode(), switch::Mode::Http)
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
                    machine::Access::Vacant(slot) => {
                        // SAFETY: Snapshot::into_shared issues Some only for this nonempty suffix.
                        let tail = unsafe { o3::buffer::raw::Source::nonempty(tail) };
                        slot.commit(o3::buffer::segments::raw::Data::from(
                            o3::buffer::storage::NonEmpty::<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>::from(
                                tail,
                            ),
                        ));
                    }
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

impl<'d, R: Request, A: Activity, S> Conn<'d, R, A, S, switch::Disabled> {
    pub fn receive_head<'scope, 'w, ID, W, L, H>(
        &mut self,
        application: std::pin::Pin<&mut H>,
        lifecycle: &mut L,
        clock: &&crate::server::date::Clock,
        ctx: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, H::Frame>,
            L::TransportTag,
            H::Mode,
        >,
        head: wire::receive::scoped::Head<'scope, 'w, 'd, W>,
        driver: &mut dope::core::driver::Local<'d>,
    ) -> Result<dope::manifold::app::receive::Outcome, wire::receive::scoped::Pending<'scope>>
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: crate::server::deadline::Mode<'d, ID, Session = S, TransportTag: 'd>,
        H: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = switch::Disabled>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <H::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        self.receive_head_loop::<0, ID, W, L, H>(
            application,
            lifecycle,
            clock,
            ctx,
            head,
            driver,
            [],
        )
    }

    pub fn receive_bytes<'w, ID, W, L, H, B: AsRef<[u8]>>(
        &mut self,
        application: std::pin::Pin<&mut H>,
        lifecycle: &mut L,
        clock: &&crate::server::date::Clock,
        mut ctx: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, H::Frame>,
            L::TransportTag,
            H::Mode,
        >,
        input: B,
        driver: &mut dope::core::driver::Local<'d>,
    ) -> dope::manifold::app::receive::Outcome
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: crate::server::deadline::Mode<'d, ID, Session = S, TransportTag: 'd>,
        H: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = switch::Disabled>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <H::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        use dope::manifold::app::receive::Outcome;
        let bytes = input.as_ref();
        let mut tail = pump::Tail::Empty;
        let flow = self.receive(
            application,
            lifecycle,
            *clock,
            &mut ctx,
            bytes,
            driver,
            &mut tail,
        );
        match (flow, tail) {
            (Flow::Closed, _) => Outcome::CloseAfter,
            (_, pump::Tail::Empty) => Outcome::Continue,
            (_, pump::Tail::Handoff { staged, .. }) => match staged {},
        }
    }
}

impl<'d, R: Request, A: Activity, S, D: sark_core::duplex::Session<'d>>
    Conn<'d, R, A, S, switch::Enabled<sark_core::duplex::machine::Machine<'d, D>>>
{
    pub fn receive_head<'scope, 'w, ID, W, L, H, Q: core::borrow::BorrowMut<Vec<u8>>>(
        &mut self,
        application: std::pin::Pin<&mut H>,
        lifecycle: &mut L,
        clock: &&crate::server::date::Clock,
        ctx: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, H::Frame>,
            L::TransportTag,
            H::Mode,
        >,
        head: wire::receive::scoped::Head<'scope, 'w, 'd, W>,
        driver: &mut dope::core::driver::Local<'d>,
        mut scratch: Q,
    ) -> Result<dope::manifold::app::receive::Outcome, wire::receive::scoped::Pending<'scope>>
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: crate::server::deadline::Mode<'d, ID, Session = S, TransportTag: 'd>,
        H: Dispatch<
                'd,
                ID,
                W,
                L,
                Request = R,
                Activity = A,
                Switch = switch::Enabled<sark_core::duplex::machine::Machine<'d, D>>,
            >,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <H::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        self.receive_head_loop::<1, ID, W, L, H>(
            application,
            lifecycle,
            clock,
            ctx,
            head,
            driver,
            [scratch.borrow_mut()],
        )
    }

    pub fn receive_scoped<'scope, 'w, const N: usize, ID, W, L, H>(
        &mut self,
        application: std::pin::Pin<&mut H>,
        lifecycle: &mut L,
        clock: &&crate::server::date::Clock,
        ctx: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, H::Frame>,
            L::TransportTag,
            H::Mode,
        >,
        input: wire::receive::scoped::Input<'scope, 'w, 'd, W>,
        driver: &mut dope::core::driver::Local<'d>,
        mut scratch: [&mut Vec<u8>; N],
    ) -> Result<dope::manifold::app::receive::Outcome, wire::receive::scoped::Pending<'scope>>
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: crate::server::deadline::Mode<'d, ID, Session = S, TransportTag: 'd>,
        H: Dispatch<
                'd,
                ID,
                W,
                L,
                Request = R,
                Activity = A,
                Switch = switch::Enabled<sark_core::duplex::machine::Machine<'d, D>>,
            >,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <H::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        use dope::manifold::app::receive::Outcome;
        const {
            assert!(N <= 1);
        }
        let Some(head) = input.head() else {
            return Ok(Outcome::Continue);
        };
        for buffer in &mut scratch {
            return self.receive_head(
                application,
                lifecycle,
                clock,
                ctx,
                head,
                driver,
                &mut **buffer,
            );
        }
        self.receive_head(application, lifecycle, clock, ctx, head, driver, Vec::new())
    }
}

pub type Empty<'out, 'a, 'w, 'd, ID, W, B, K, M> = slot::Occupied<
    'out,
    Output<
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
        MaybeUninit<Charge>,
        false,
    >,
>;

pub type Full<'out, 'a, 'w, 'd, ID, W, B, K, M, C = MaybeUninit<Charge>> = slot::Occupied<
    'out,
    Output<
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
        C,
        true,
    >,
>;

pub struct Turn<'a, 'd, A, S, T: Engine<'d>, C> {
    pub ranges: &'a mut sark_core::body::ingress::Ranges,
    pub chunked: &'a mut crate::wire::body::chunked::Chunked,
    pub discard_remaining: &'a mut usize,
    pub deferred_action: &'a mut Option<fixed::Body<'d>>,
    pub transitions: &'a mut T,
    pub session: &'a mut S,
    pub active: &'a mut A,
    pub capture: C,
    pub connection: Connection,
    pub deferred: &'a mut Connection,
    pub tail: &'a mut pump::Tail<T::Staged>,
    pub origin: usize,
    pub remaining: u32,
    pub checkpoint: usize,
    pub minimum: usize,
    pub head_progress: Head,
    pub body_progress: Body,
}

impl<'d, A: Activity, S, T: Engine<'d>, C: Default> Turn<'_, 'd, A, S, T, C> {
    /// # Safety
    /// State is the original live request, with no outstanding selected-field owners.
    pub unsafe fn pause_head<'out, 'n, 'w, ID, W, B, K, M, L, R: Request>(
        &mut self,
        state: *const R,
        input: &mut crate::Cursor<'_, '_>,
        mut native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        lifecycle: &mut L,
        id: conn::Id<'d, ID>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: wire::Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: o3::mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        input.consume_max(usize::MAX);
        native.get_mut().truncate(self.checkpoint);
        self.head_progress = Head::Pending;
        unsafe { self.idle(state, input, native, lifecycle, id) }
    }

    /// # Safety
    /// State is the original live request, with no outstanding selected-field owners.
    pub unsafe fn reject_line<'out, 'n, 'w, ID, W, B, K, M, L, R: Request>(
        &mut self,
        state: *const R,
        input: &mut crate::Cursor<'_, '_>,
        reason: parsing::Rejection<'d>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        lifecycle: &mut L,
        id: conn::Id<'d, ID>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: wire::Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: o3::mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        let exchange = lifecycle.open(self.session, id);
        unsafe { self.reject_request(state, input, lifecycle, id, exchange, (), reason, native) }
    }

    /// # Safety
    /// State is the original request; Source holds its only remaining field ownership.
    pub unsafe fn reject_request<'out, 'n, 'w, ID, W, B, K, M, L, Source, R: Request>(
        &mut self,
        state: *const R,
        input: &mut crate::Cursor<'_, '_>,
        lifecycle: &mut L,
        id: conn::Id<'d, ID>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        source: Source,
        reason: parsing::Rejection<'d>,
        mut native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: wire::Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: o3::mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        self.ranges.clear();
        reject::<_, L, true>(lifecycle, exchange, reason, self.deferred_action);
        drop(source);
        native.get_mut().truncate(self.checkpoint);
        self.capture = <L::Response as Default>::default();
        unsafe { self.idle(state, input, native, lifecycle, id) }
    }

    pub(super) fn settle(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        staged: Option<T::Staged>,
    ) -> Result<(), pump::Reject> {
        *self.tail = input.settle(
            staged,
            self.origin,
            matches!(self.connection, Connection::Close) || self.deferred_action.is_some(),
        )?;
        *self.deferred = self.connection;
        Ok(())
    }

    pub fn complete<'out, 'n, 'w, ID, W, B, K, M, Z, L>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Full<'out, 'n, 'w, 'd, ID, W, B, K, M, Z>,
        lifecycle: &mut L,
        id: conn::Id<'d, ID>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: wire::Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        Z: Measurement + Copy,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        self.settle(input, None)?;
        Ok(publish(native, lifecycle, self.session, id, self.connection).map(|()| Flow::Continue))
    }

    /// # Safety
    /// State is the original live request, with no outstanding selected-field owners.
    pub unsafe fn idle<'out, 'n, 'w, ID, W, B, K, M, L, R: Request>(
        &mut self,
        state: *const R,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        lifecycle: &mut L,
        id: conn::Id<'d, ID>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: wire::Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: o3::mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        self.settle(input, None)?;
        if let Some(reason) = *self.deferred_action {
            if native.is_empty() {
                *self.deferred_action = None;
                *self.deferred = Connection::Close;
                self.connection = Connection::Close;
                if !reason.is_empty() {
                    let native = Output::stage(native, reason);
                    return Ok(
                        publish(native, lifecycle, self.session, id, self.connection)
                            .map(|()| Flow::Continue),
                    );
                }
            }
            Output::finish(native, self.connection.into());
            return Ok(Ok(Flow::Continue));
        }
        let flow = if self.active.is_active() {
            self.connection = Connection::KeepAlive;
            Flow::Admitted
        } else {
            Flow::Continue
        };
        if unsafe { &*state }.has_work() && self.checkpoint == 0 {
            Output::finish_and_wake(native, self.connection.into());
        } else {
            Output::finish(native, self.connection.into());
        }
        Ok(Ok(flow))
    }

    pub fn interim<'out, 'n, 'w, ID, W, B, K, M, L>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        lifecycle: &mut L,
        id: conn::Id<'d, ID>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: wire::Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: o3::mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        self.settle(input, None)?;
        let reason = if let Some(reason) = *self.deferred_action
            && native.is_empty()
        {
            *self.deferred_action = None;
            *self.deferred = Connection::Close;
            self.connection = Connection::Close;
            reason
        } else {
            crate::CONTINUE_100
        };
        if reason.is_empty() {
            Output::finish(native, self.connection.into());
            Ok(Ok(Flow::Continue))
        } else {
            let native = Output::stage(native, reason);
            Ok(
                publish(native, lifecycle, self.session, id, self.connection)
                    .map(|()| Flow::Continue),
            )
        }
    }

    pub fn flush<'out, 'n, 'w, ID, W, B, K, M>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: wire::Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + 'd,
        M: exec::Mode,
    {
        self.settle(input, None)?;
        Output::finish(native, self.connection.into());
        Ok(Ok(Flow::Continue))
    }

    pub fn stream<'out, 'n, 'w, ID, W, B, K, M>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: wire::Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + 'd,
        M: exec::Mode,
    {
        self.settle(input, None)?;
        let flow = if self.deferred_action.is_none() {
            self.connection = Connection::KeepAlive;
            Flow::Admitted
        } else {
            Flow::Continue
        };
        Output::finish(native, self.connection.into());
        Ok(Ok(flow))
    }

    pub fn switched<'out, 'n, 'w, ID, W, B, K, M>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        staged: Result<T::Staged, pump::Reject>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: wire::Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + 'd,
        M: exec::Mode,
    {
        let staged = match staged {
            Ok(staged) => staged,
            Err(error) => {
                input.clear();
                *self.deferred = self.connection;
                return Err(error);
            }
        };
        self.settle(input, Some(staged))?;
        Output::finish(native, self.connection.into());
        Ok(Ok(Flow::Continue))
    }
}

pub trait Dispatch<'d, ID, W, L>
where
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
{
    type Request: Request;
    type Activity: Activity;
    type Switch: Engine<'d>;
    type Frame: data::raw::Payload<'d> + 'd;
    type Mode: exec::Mode;
    const METHODS: u8;

    fn dispatch<'out, 'a, 'w>(
        self: std::pin::Pin<&mut Self>,
        input: &mut crate::Cursor<'_, '_>,
        state: &mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        lifecycle: &mut L,
        clock: &crate::server::date::Clock,
        id: conn::Id<'d, ID>,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        Completion,
        Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    >
    where
        'd: 'a + 'w;

    fn route<'input, 'cursor, 'fresh, 'out, 'a, 'w>(
        self: std::pin::Pin<&mut Self>,
        request: sark_http::h1::head::line::Request<&'input mut crate::Cursor<'cursor, 'fresh>>,
        state: &mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        lifecycle: &mut L,
        clock: &crate::server::date::Clock,
        id: conn::Id<'d, ID>,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        Completion,
        Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    >
    where
        'd: 'a + 'w;

    fn route_stored<'out, 'a, 'w>(
        self: std::pin::Pin<&mut Self>,
        request: sark_http::h1::head::line::Request<recv::Buffer>,
        input: &mut crate::Cursor<'_, '_>,
        state: &mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        lifecycle: &mut L,
        clock: &crate::server::date::Clock,
        id: conn::Id<'d, ID>,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        Completion,
        Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    >
    where
        'd: 'a + 'w;

    type Task;
    type Quotas;

    fn poll_selected<const ACTIVATE: bool>(
        member: o3::depot::arena::slab::raw::Anchored<'_, Self::Task, ID>,
        active: &mut Self::Activity,
        session: &mut L::Session,
        deferred: &mut Connection,
        deferred_action: &mut Option<fixed::Body<'d>>,
        quotas: &mut Self::Quotas,
        lifecycle: &mut L,
        clock: &crate::server::date::Clock,
        ctx: &mut conn::Ctx<
            '_,
            '_,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
        driver: &mut dope::core::driver::Local<'d>,
        poll_future: bool,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    ) -> ControlFlow<()>;

    fn audit_request(state: &Self::Request) -> (usize, usize, usize);
    fn audit_active(active: &Self::Activity) -> (usize, usize);

    fn cancel_request(state: &mut Self::Request, lifecycle: &mut L);

    fn cancel_selected(
        member: o3::depot::arena::slab::raw::Anchored<'_, Self::Task, ID>,
        active: &mut Self::Activity,
        quotas: &mut Self::Quotas,
        lifecycle: &mut L,
        exchange: Option<exchange::Id<conn::Id<'d, ID>, u64>>,
    );

    fn poll<const ACTIVATE: bool>(
        self: std::pin::Pin<&mut Self>,
        connection: &mut Conn<'d, Self::Request, Self::Activity, L::Session, Self::Switch>,
        lifecycle: &mut L,
        clock: &crate::server::date::Clock,
        ctx: &mut conn::Ctx<
            '_,
            '_,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
        driver: &mut dope::core::driver::Local<'d>,
        poll_future: bool,
    ) -> ControlFlow<()>;

    fn cancel(
        self: std::pin::Pin<&mut Self>,
        connection: &mut Conn<'d, Self::Request, Self::Activity, L::Session, Self::Switch>,
        lifecycle: &mut L,
        id: conn::Id<'d, ID>,
    );
}

pub fn poll<'s, 'w, 'd: 'w, const ACTIVATE: bool, const N: usize, ID, W, L, D>(
    pool: &mut dope::core::executor::task::storage::scope::Scope<
        's,
        std::pin::Pin<
            &mut dope::core::executor::task::storage::fixed::Slab<
                'd,
                D::Task,
                N,
                ID,
                o3::depot::arena::slab::Heap,
            >,
        >,
    >,
    quotas: &mut D::Quotas,
    connection: &mut Conn<'d, D::Request, D::Activity, L::Session, D::Switch>,
    lifecycle: &mut L,
    clock: &crate::server::date::Clock,
    ctx: &mut conn::Ctx<
        '_,
        'w,
        'd,
        ID,
        W,
        sark_core::manifold::Content<'d, D::Frame>,
        L::TransportTag,
        D::Mode,
    >,
    driver: &mut dope::core::driver::Local<'d>,
    poll_future: bool,
) -> ControlFlow<()>
where
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: Dispatch<'d, ID, W, L>,
    D::Activity: Activity<Key = dope::core::executor::task::storage::fixed::Id<'s, 'd, ID>>,
{
    let Some(exchange) = lifecycle.current(&connection.session, ctx.id()) else {
        return ControlFlow::Break(());
    };
    let Some(key) = <D::Activity as Activity>::key(&connection.active) else {
        return ControlFlow::Continue(());
    };
    let Some(member) = pool.entry(key) else {
        ctx.close_after();
        lifecycle.observe(life::Event::TaskCancelled(exchange));
        exchange.retire(lifecycle, life::Outcome::Cancelled);
        return ControlFlow::Break(());
    };
    D::poll_selected::<ACTIVATE>(
        member,
        &mut connection.active,
        &mut connection.session,
        &mut connection.deferred,
        &mut connection.deferred_action,
        quotas,
        lifecycle,
        clock,
        ctx,
        driver,
        poll_future,
        exchange,
    )
}

fn cancel_selected<'s, 'd, const N: usize, ID, W, L, D>(
    pool: &mut dope::core::executor::task::storage::scope::Scope<
        's,
        std::pin::Pin<
            &mut dope::core::executor::task::storage::fixed::Slab<
                'd,
                D::Task,
                N,
                ID,
                o3::depot::arena::slab::Heap,
            >,
        >,
    >,
    quotas: &mut D::Quotas,
    active: &mut D::Activity,
    lifecycle: &mut L,
    exchange: Option<exchange::Id<conn::Id<'d, ID>, u64>>,
) where
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
    D: Dispatch<'d, ID, W, L>,
    D::Activity: Activity<Key = dope::core::executor::task::storage::fixed::Id<'s, 'd, ID>>,
{
    let Some(key) = <D::Activity as Activity>::key(active) else {
        return;
    };
    match pool.entry(key) {
        Some(member) => D::cancel_selected(member, active, quotas, lifecycle, exchange),
        None => {
            *active = Default::default();
            if let Some(exchange) = exchange {
                lifecycle.observe(life::Event::TaskCancelled(exchange));
                exchange.retire(lifecycle, life::Outcome::Cancelled);
            }
        }
    }
}

pub fn cancel<'s, 'd, const N: usize, ID, W, L, D>(
    pool: &mut dope::core::executor::task::storage::scope::Scope<
        's,
        std::pin::Pin<
            &mut dope::core::executor::task::storage::fixed::Slab<
                'd,
                D::Task,
                N,
                ID,
                o3::depot::arena::slab::Heap,
            >,
        >,
    >,
    quotas: &mut D::Quotas,
    connection: &mut Conn<'d, D::Request, D::Activity, L::Session, D::Switch>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
) where
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
    D: Dispatch<'d, ID, W, L>,
    D::Activity: Activity<Key = dope::core::executor::task::storage::fixed::Id<'s, 'd, ID>>,
{
    let exchange = lifecycle.current(&connection.session, id);
    cancel_selected::<N, ID, W, L, D>(pool, quotas, &mut connection.active, lifecycle, exchange);
}

pub fn cancel_stream<'s, 'd, const N: usize, ID, W, L, M, D>(
    pool: &mut dope::core::executor::task::storage::scope::Scope<
        's,
        std::pin::Pin<
            &mut dope::core::executor::task::storage::fixed::Slab<
                'd,
                D::Task,
                N,
                ID,
                o3::depot::arena::slab::Heap,
            >,
        >,
    >,
    quotas: &mut D::Quotas,
    connection: &mut Conn<'d, D::Request, D::Activity, L::Session, D::Switch>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
) where
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
    M: exec::Mode,
    D: Dispatch<
            'd,
            ID,
            W,
            L,
            Mode = M,
            Activity = Active<
                dope::core::executor::task::storage::fixed::Id<'s, 'd, ID>,
                (
                    dope::manifold::network::connection::egress::NonEmpty<
                        crate::server::payload::Frame<'d>,
                        M::Bound,
                    >,
                    L::TransportTag,
                ),
            >,
        >,
{
    let exchange = lifecycle.current(&connection.session, id);
    super::raw::cancel_pending(
        &mut connection.active,
        lifecycle,
        &mut connection.session,
        id,
    );
    cancel_selected::<N, ID, W, L, D>(pool, quotas, &mut connection.active, lifecycle, exchange);
}

pub fn begin<'out, 'a, 'w, 'd: 'a + 'w, ID, W, L, D>(
    application: std::pin::Pin<&mut D>,
    input: &mut crate::Cursor<'_, '_>,
    state: &mut D::Request,
    turn: &mut Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    lifecycle: &mut L,
    clock: &crate::server::date::Clock,
    id: conn::Id<'d, ID>,
    native: Empty<
        'out,
        'a,
        'w,
        'd,
        ID,
        W,
        sark_core::manifold::Content<'d, D::Frame>,
        L::TransportTag,
        D::Mode,
    >,
) -> ControlFlow<
    Completion,
    Empty<
        'out,
        'a,
        'w,
        'd,
        ID,
        W,
        sark_core::manifold::Content<'d, D::Frame>,
        L::TransportTag,
        D::Mode,
    >,
>
where
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: Dispatch<'d, ID, W, L>,
{
    let reason = match sark_http::h1::head::line::Request::parse_with(&mut *input, D::METHODS) {
        Ok(Some(request)) => {
            return application.route(request, state, turn, lifecycle, clock, id, native);
        }
        Ok(None) => match crate::wire::head::start(input.as_ref()) {
            Ok(source) => {
                state.pending_line(source);
                return ControlFlow::Break(unsafe {
                    turn.pause_head(state, input, native, lifecycle, id)
                });
            }
            Err(reason) => reason,
        },
        Err(_) => parsing::Rejection::Close(sark_http::h1::codec::canned::BAD_REQUEST),
    };
    ControlFlow::Break(unsafe { turn.reject_line(state, input, reason, native, lifecycle, id) })
}

impl<'d, R: Request, A: Activity, S, T: Engine<'d>> Conn<'d, R, A, S, T> {
    pub fn notify<'w, const ACTIVATE: bool, const N: usize, ID, W, L, D>(
        &mut self,
        application: std::pin::Pin<&mut D>,
        lifecycle: &mut L,
        clock: &&crate::server::date::Clock,
        ctx: &mut conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, D::Frame>,
            L::TransportTag,
            D::Mode,
        >,
        driver: &mut dope::core::driver::Local<'d>,
        mut scratch: [&mut Vec<u8>; N],
    ) where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: crate::server::deadline::Mode<'d, ID, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        const {
            assert!(N <= 1 && N <= T::SCRATCH);
        }
        let id = ctx.id();
        let now = lifecycle.begin(driver.driver_ref().clock().now());
        let progress = if ACTIVATE {
            match self.transitions.raw_mut() {
                Ok(raw) => {
                    if N == 0 {
                        activate_raw(raw, ctx, driver, &mut Vec::new());
                    } else {
                        for buffer in &mut scratch {
                            activate_raw(raw, ctx, driver, &mut **buffer);
                        }
                    }
                    Progress::default()
                }
                Err(switch::Mode::Switching(_)) => Progress::default(),
                Err(switch::Mode::Http) => {
                    if self.deferred_action.is_some() || self.can_resume() {
                        self.send(application, lifecycle, *clock, ctx, driver, true)
                    } else {
                        self.activate(application, lifecycle, *clock, ctx, driver, true);
                        Progress::default()
                    }
                }
            }
        } else if matches!(self.transitions.mode(), switch::Mode::Raw(_)) {
            Progress::default()
        } else {
            self.send(application, lifecycle, *clock, ctx, driver, false)
        };
        let deadline = lifecycle.finish(id, now, progress.head(), progress.body());
        if let Err(cause) = deadline.try_apply(ctx, now) {
            ctx.reject_deadline(cause);
        }
    }

    fn receive_head_loop<'scope, 'w, const N: usize, ID, W, L, D>(
        &mut self,
        mut application: std::pin::Pin<&mut D>,
        lifecycle: &mut L,
        clock: &&crate::server::date::Clock,
        mut ctx: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, D::Frame>,
            L::TransportTag,
            D::Mode,
        >,
        mut head: wire::receive::scoped::Head<'scope, 'w, 'd, W>,
        driver: &mut dope::core::driver::Local<'d>,
        mut scratch: [&mut Vec<u8>; N],
    ) -> Result<dope::manifold::app::receive::Outcome, wire::receive::scoped::Pending<'scope>>
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: crate::server::deadline::Mode<'d, ID, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        use dope::manifold::{
            app::receive::{Failure, Outcome},
            network::connection::egress::Pending,
        };
        use sark_core::duplex::machine;
        const {
            assert!(N == T::SCRATCH);
        }
        loop {
            let outcome = 'receive: {
                for buffer in &mut scratch {
                    match self.transitions.raw_mut() {
                        Ok(raw) => {
                            break 'receive receive_raw(
                                raw,
                                &mut ctx,
                                &head,
                                driver,
                                &mut **buffer,
                            );
                        }
                        Err(switch::Mode::Switching(_)) => return Err(head.defer()),
                        Err(switch::Mode::Http) => {}
                    }
                }
                let input = head.input();
                let bytes = input.as_ref();
                let mut tail = pump::Tail::Empty;
                let flow = self.receive(
                    application.as_mut(),
                    lifecycle,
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
                        self.receive_handoff(input, head.budget(), range)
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
            if ctx.pending_output() == Pending::Present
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
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, sark_core::manifold::Content<'d, B>, K, M>,
        driver: &mut dope::core::driver::Local<'d>,
        mut scratch: [&mut Vec<u8>; N],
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
        self.discard_remaining = 0;
        if T::SCRATCH != 0
            && !self.has_work()
            && let Ok(raw) = self.transitions.raw_mut()
        {
            if N == 0 {
                finish_raw(raw, ctx, driver, &mut Vec::new());
            } else {
                for buffer in &mut scratch {
                    finish_raw(raw, ctx, driver, &mut **buffer);
                }
            }
        }
    }

    pub fn drain<'w, const N: usize, ID, W, B, K, M>(
        &mut self,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, sark_core::manifold::Content<'d, B>, K, M>,
        driver: &mut dope::core::driver::Local<'d>,
        mut scratch: [&mut Vec<u8>; N],
    ) -> dope::manifold::network::listener::handler::Drain
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
    {
        use dope::manifold::network::listener::handler::Drain;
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
            for buffer in &mut scratch {
                return finish_raw(raw, ctx, driver, &mut **buffer);
            }
            return finish_raw(raw, ctx, driver, &mut Vec::new());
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
        if self.deferred_action.is_some() || self.active.is_active() {
            Drain::Pending
        } else {
            Drain::Complete
        }
    }

    pub fn retired<ID, W, L, D>(&mut self, lifecycle: &mut L, ctx: conn::Retired<'_, 'd, ID>)
    where
        ID: Identity,
        W: wire::Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
    {
        let id = ctx.id();
        sequence::Mode::close(lifecycle, &mut self.session, id);
        if let Some(observer) = lifecycle.observer() {
            let (roots, bytes, chunks) = D::audit_request(&self.state);
            let (owners, staged_bytes) = D::audit_active(&self.active);
            let mut snapshot = life::audit::Snapshot::default()
                .request(
                    roots,
                    self.recv.remaining() + bytes,
                    usize::from(!self.recv.is_empty()) + chunks,
                    roots,
                )
                .task(owners, owners, 0)
                .owners(owners)
                .stage_bytes(staged_bytes)
                .conn_ready(0);
            if owners == 0 {
                snapshot = snapshot.owner_bytes(0);
            }
            life::Observer::audit(observer, id, snapshot);
            life::Observer::observe(observer, life::Event::SessionClosed(id));
        }
    }

    pub fn close<ID, W, L, D>(
        &mut self,
        application: std::pin::Pin<&mut D>,
        lifecycle: &mut L,
        id: conn::Id<'d, ID>,
    ) where
        ID: Identity,
        W: wire::Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
    {
        lifecycle.observe(life::Event::SessionClosing(id));
        if let Ok(raw) = self.transitions.raw_mut() {
            raw.retire();
            return;
        }
        D::cancel_request(&mut self.state, lifecycle);
        application.cancel(self, lifecycle, id);
        self.state.clear();
        self.ranges.clear();
        self.recv = Default::default();
        self.discard_remaining = 0;
        self.deferred_action = None;
        self.deferred = Connection::KeepAlive;
    }

    pub fn activate<'w, ID, W, L, D>(
        &mut self,
        application: std::pin::Pin<&mut D>,
        lifecycle: &mut L,
        clock: &crate::server::date::Clock,
        ctx: &mut conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, D::Frame>,
            L::TransportTag,
            D::Mode,
        >,
        driver: &mut dope::core::driver::Local<'d>,
        poll_future: bool,
    ) where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
    {
        if !self.active.is_active()
            || (!poll_future
                && ctx.pending_output()
                    == dope::manifold::network::connection::egress::Pending::Present)
        {
            return;
        }
        let _ = application.poll::<true>(self, lifecycle, clock, ctx, driver, poll_future);
    }

    pub fn send<'w, ID, W, L, D>(
        &mut self,
        mut application: std::pin::Pin<&mut D>,
        lifecycle: &mut L,
        clock: &crate::server::date::Clock,
        ctx: &mut conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, D::Frame>,
            L::TransportTag,
            D::Mode,
        >,
        driver: &mut dope::core::driver::Local<'d>,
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
        if self.active.is_active()
            && application
                .as_mut()
                .poll::<false>(self, lifecycle, clock, ctx, driver, poll_future)
                .is_break()
        {
            return Progress::default();
        }
        if matches!(self.transitions.mode(), switch::Mode::Switching(_))
            || self.send_reason(ctx, driver).is_break()
            || !self.can_resume()
            || self.deferred != Connection::KeepAlive
        {
            return Progress::default();
        }
        let mut tail = pump::Tail::Empty;
        let (flow, progress) = self.run(
            application.as_mut(),
            lifecycle,
            clock,
            ctx,
            &[],
            driver,
            &mut tail,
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
        ctx: &mut conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, D::Frame>,
            L::TransportTag,
            D::Mode,
        >,
        fresh: &[u8],
        driver: &mut dope::core::driver::Local<'d>,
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
            application.as_mut(),
            lifecycle,
            clock,
            ctx,
            fresh,
            driver,
            tail,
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
        ctx: &mut conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            W,
            sark_core::manifold::Content<'d, D::Frame>,
            L::TransportTag,
            D::Mode,
        >,
        mut fresh: &[u8],
        driver: &mut dope::core::driver::Local<'d>,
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
                    switch::Mode::Switching(kind) => {
                        break 'prepare recv::append(
                            &mut self.recv,
                            pump::Operation::Switch(kind),
                            fresh,
                        );
                    }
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
                            } else {
                                Progress::default()
                            };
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
            let mut input = if self.recv.is_empty() {
                crate::Cursor::Borrowed((&mut self.recv, fresh))
            } else {
                if let Err(error) = recv::append(&mut self.recv, pump::Operation::Prepare, fresh) {
                    Output::close_after(native);
                    lifecycle.diagnostic(&Failure::Pump(error));
                    return (Flow::Closed, Progress::default());
                }
                crate::Cursor::Buffered(&mut self.recv)
            };
            let minimum = native.remaining().min(1024);
            let mut turn = Turn {
                ranges: &mut self.ranges,
                chunked: &mut self.chunked,
                discard_remaining: &mut self.discard_remaining,
                deferred_action: &mut self.deferred_action,
                transitions: &mut self.transitions,
                session: &mut self.session,
                active: &mut self.active,
                capture: L::Response::default(),
                connection: self.deferred,
                deferred: &mut self.deferred,
                tail,
                origin: fresh.len(),
                remaining: 32,
                checkpoint: 0,
                minimum,
                head_progress: Head::Unchanged,
                body_progress: Body::None,
            };
            let result = loop {
                if turn.remaining == 0
                    || native.remaining() < minimum
                    || matches!(turn.connection, Connection::Close)
                    || (input.as_ref().is_empty() && !self.state.has_work())
                {
                    break unsafe { turn.idle(&self.state, &mut input, native, lifecycle, id) };
                }
                turn.remaining -= 1;
                turn.head_progress = Head::Ready;
                turn.checkpoint = native.len();
                match application.as_mut().dispatch(
                    &mut input,
                    &mut self.state,
                    &mut turn,
                    lifecycle,
                    clock,
                    id,
                    native,
                ) {
                    ControlFlow::Continue(next) => native = next,
                    ControlFlow::Break(result) => break result,
                }
            };
            let Turn {
                discard_remaining,
                capture: _capture,
                tail,
                mut head_progress,
                body_progress,
                ..
            } = turn;
            if *discard_remaining != 0 || self.state.has_input() {
                head_progress = Head::Body;
            }
            let flow = match result {
                Ok(Ok(Flow::Closed)) => return (Flow::Closed, Progress::default()),
                Ok(Ok(flow)) => flow,
                Ok(Err(cause)) => {
                    ctx.reject_write(cause);
                    *tail = pump::Tail::Empty;
                    return (Flow::Closed, Progress::default());
                }
                Err(error) => {
                    ctx.close_after();
                    lifecycle.diagnostic(&Failure::Pump(error));
                    return (Flow::Closed, Progress::default());
                }
            };
            if let Some(prefix) = wire::receive::discard::Prefix::try_new(*discard_remaining)
                && matches!(
                    ctx.try_discard(prefix),
                    wire::receive::discard::Start::Started
                )
            {
                *discard_remaining = 0;
            }
            return (flow, Progress::new(head_progress, body_progress));
        };
        match cause {
            write::error::Admission::Deferred(_) => {
                let body = self.state.has_input();
                let progress = match (fresh.is_empty(), body) {
                    (false, true) => Progress::new(Head::Body, Body::Progress),
                    (false, false) => Progress::new(Head::Pending, Body::None),
                    (true, false) if !self.recv.is_empty() => {
                        Progress::new(Head::Pending, Body::None)
                    }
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
            write::error::Admission::Closed => return (Flow::Closed, Progress::default()),
            write::error::Admission::Rejected(cause) => {
                ctx.reject_write(write::body::Failure::Capacity(cause));
                return (Flow::Closed, Progress::default());
            }
        }
    }
}

pub(super) fn advance_request<const HEAD: bool, K: Copy, L: sequence::Mode<K>>(
    lifecycle: &mut L,
    exchange: exchange::Id<K, u64>,
    rest: &mut crate::Cursor<'_, '_>,
    ranges: &mut sark_core::body::ingress::Ranges,
    discard_remaining: &mut usize,
    connection: &mut Connection,
    consumed: usize,
    discard: usize,
    next: Connection,
) -> Result<(), crate::wire::InputError> {
    if let Err(error) = rest.advance(consumed) {
        ranges.clear();
        return Err(error);
    }
    if discard != 0 {
        *discard_remaining = discard - rest.consume_max(discard);
    }
    ranges.clear();
    *connection = connection.join(next);
    if HEAD {
        lifecycle.observe(life::Event::InputFinished(exchange));
    }
    Ok(())
}

pub(super) fn retire<K: Copy, L: sequence::Mode<K>, S>(
    lifecycle: &mut L,
    exchange: exchange::Id<K, u64>,
    capture: &mut L::Response,
    source: S,
) {
    exchange.retire(lifecycle, life::Outcome::Completed);
    drop(source);
    *capture = Default::default();
}
