use crate::{
    Cursor, pump,
    server::{
        date,
        deadline::{self, Body, Head, Progress},
        payload,
    },
    switch::{self, Engine},
    wire::{Failure, InputError, head::Connection, parsing, recv},
};
use dope::{
    core::{
        driver::{self, route::Identity},
        executor::task::storage::{
            fixed::{Id, Slab},
            scope::Scope,
        },
    },
    manifold::{
        app::receive::Outcome,
        network::{
            connection::{
                egress::{self, Pending, exec, reserve},
                slot::types::CloseGate,
            },
            listener::{
                conn::{
                    self,
                    write::{self, HEADER_CAPACITY, Measurement, Output, body, error},
                },
                handler::Drain,
            },
            wire::{
                self,
                receive::{self, discard, mode, scoped},
            },
        },
    },
    net::link::egress::{Charge, data},
};
use o3::{
    buffer::{
        self, View, hold,
        resident::{self, bound},
        segments, storage,
        write::{Sink as _, consume::Consume as _},
    },
    depot::arena::slab::Heap,
    mem::slot,
};
use sark_core::{
    duplex::{self, machine},
    life::{
        self,
        audit::Snapshot,
        exchange,
        response::{Capture, Record},
        sequence,
    },
    manifold::Content,
};
use sark_http::{
    field::scan,
    h1::{
        codec::canned,
        head::{self, line},
    },
    payload::{fixed, response::dispatch::Sync},
};
use std::{
    mem::{self, MaybeUninit},
    num::NonZero,
    ops::ControlFlow,
    pin::Pin,
};

pub mod raw;

pub(crate) const MINIMUM: usize = 1024;

pub struct Conn<'d, R, A, S, T> {
    pub recv: recv::Buffer,
    pub receive: raw::Receiving,
    pub state: R,
    pub response: Response<'d, A, S>,
    pub transitions: T,
}

impl<'d, R: Request, A: raw::Activity, S, T> Conn<'d, R, A, S, T> {
    pub fn can_resume(&self) -> bool {
        self.state.has_work()
            || (self.response.connection == Connection::KeepAlive && !self.recv.is_empty())
    }

    pub fn has_work(&self) -> bool {
        self.can_resume() || self.response.reason.is_some() || self.response.active.is_active()
    }
}

impl<'d, R: Request, A: raw::Activity, S, T: switch::Engine<'d>> Conn<'d, R, A, S, T> {
    pub fn can_receive(&self) -> bool {
        matches!(self.transitions.mode(), switch::Mode::Http)
            && matches!(self.response.connection, Connection::Close)
            && !self.response.active.is_active()
            && self.response.reason.is_none()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Flow {
    Continue,
    Admitted,
    Closed,
}

pub struct Response<'d, A, S> {
    pub active: A,
    pub session: S,
    pub reason: Option<fixed::Body<'d>>,
    pub connection: Connection,
}

impl<'d, A, S> Response<'d, A, S> {
    fn send<'w, ID, W, B, K, M>(
        &mut self,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, B>, K, M>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        B: data::raw::Payload<'d> + 'd,
        K: Copy + Default + 'd,
        M: exec::Mode,
    {
        let Some(reason) = self.reason else {
            return ControlFlow::Continue(());
        };
        self.connection = Connection::Close;
        let failure = 'write: {
            if reason.is_empty() {
                break 'write None;
            }
            let value = match body::prepare::<_, M::Bound>(reason.as_slice()) {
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
                        body::Error::Deferred(_) => return ControlFlow::Break(()),
                        body::Error::Closed => None,
                        body::Error::Rejected(cause) => Some(body::Failure::Capacity(cause)),
                        body::Error::Unavailable(cause) => Some(body::Failure::Reserve(cause)),
                    }
                }
            }
        };
        self.reason = None;
        match failure {
            Some(cause) => ctx.reject_write(cause),
            None => ctx.close_after(),
        }
        ControlFlow::Break(())
    }

    pub fn poll<'s, 'w, const ACTIVATE: bool, const N: usize, ID, W, L, D>(
        &mut self,
        pool: &mut Scope<'s, Pin<&mut Slab<'d, D::Task, N, ID, Heap>>>,
        quotas: &mut D::Quotas,
        life: &mut L,
        clock: &date::Clock,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        driver: &mut driver::Local<'d>,
        polling: bool,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: raw::Dispatch<'d, ID, W, L, Activity = A>,
        A: raw::Activity<Key = Id<'s, 'd, ID>>,
    {
        let Some(exchange) = life.current(&self.session, ctx.id()) else {
            return ControlFlow::Break(());
        };
        let Some(key) = <A as raw::Activity>::key(&self.active) else {
            return ControlFlow::Continue(());
        };
        let Some(member) = pool.entry(key) else {
            ctx.close_after();
            life.observe(life::Event::TaskCancelled(exchange));
            exchange.retire(life, life::Outcome::Cancelled);
            return ControlFlow::Break(());
        };
        D::poll_slot::<ACTIVATE>(
            member, self, quotas, life, clock, ctx, driver, polling, exchange,
        )
    }

    fn discard<'s, const N: usize, ID, W, L, D>(
        &mut self,
        pool: &mut Scope<'s, Pin<&mut Slab<'d, D::Task, N, ID, Heap>>>,
        quotas: &mut D::Quotas,
        life: &mut L,
        exchange: Option<exchange::Id<conn::Id<'d, ID>, u64>>,
    ) where
        ID: Identity,
        W: wire::Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S>,
        D: raw::Dispatch<'d, ID, W, L, Activity = A>,
        A: raw::Activity<Key = Id<'s, 'd, ID>>,
    {
        let Some(key) = <A as raw::Activity>::key(&self.active) else {
            return;
        };
        match pool.entry(key) {
            Some(member) => D::cancel_slot(member, &mut self.active, quotas, life, exchange),
            None => {
                self.active = Default::default();
                if let Some(exchange) = exchange {
                    life.observe(life::Event::TaskCancelled(exchange));
                    exchange.retire(life, life::Outcome::Cancelled);
                }
            }
        }
    }
}

impl<'s, 'd, ID: Identity, S> Response<'d, Option<Id<'s, 'd, ID>>, S> {
    pub fn cancel<const N: usize, W, L, D>(
        &mut self,
        pool: &mut Scope<'s, Pin<&mut Slab<'d, D::Task, N, ID, Heap>>>,
        quotas: &mut D::Quotas,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) where
        W: wire::Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S>,
        D: raw::Dispatch<'d, ID, W, L, Activity = Option<Id<'s, 'd, ID>>>,
    {
        let exchange = life.current(&self.session, id);
        self.discard::<N, ID, W, L, D>(pool, quotas, life, exchange);
    }
}

impl<'s, 'd, ID: Identity, B: bound::Bound, K: Copy, S>
    Response<'d, raw::Active<Id<'s, 'd, ID>, (egress::NonEmpty<payload::Frame<'d>, B>, K)>, S>
{
    pub fn cancel<const N: usize, W, L, D>(
        &mut self,
        pool: &mut Scope<'s, Pin<&mut Slab<'d, D::Task, N, ID, Heap>>>,
        quotas: &mut D::Quotas,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) where
        W: wire::Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag = K>,
        D: raw::Dispatch<
                'd,
                ID,
                W,
                L,
                Activity = raw::Active<
                    Id<'s, 'd, ID>,
                    (egress::NonEmpty<payload::Frame<'d>, B>, K),
                >,
            >,
        D::Mode: exec::Mode<Bound = B>,
    {
        let exchange = life.current(&self.session, id);
        self.active.cancel(life, &mut self.session, id);
        self.discard::<N, ID, W, L, D>(pool, quotas, life, exchange);
    }
}

type Completion = Result<Result<Flow, body::Failure>, pump::Reject>;

pub trait Request {
    fn has_input(&self) -> bool;
    fn has_work(&self) -> bool;
    fn pending_line(&mut self, source: recv::Buffer);
    fn clear(&mut self);

    fn begin<'out, 'a, 'w, 'd: 'a + 'w, ID, W, L, D>(
        &mut self,
        app: Pin<&mut D>,
        input: &mut Cursor<'_, '_>,
        turn: &mut raw::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
        life: &mut L,
        clock: &date::Clock,
        id: conn::Id<'d, ID>,
        native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    ) -> ControlFlow<
        Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    >
    where
        ID: Identity,
        W: wire::Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
        D: raw::Dispatch<'d, ID, W, L, Request = Self>,
        Self: Sized,
    {
        let reason = match line::Request::parse_with(&mut *input, D::METHODS) {
            Ok(Some(request)) => {
                return app.route(request, self, turn, life, clock, id, native);
            }
            Ok(None) => {
                let bytes = input.as_ref();
                if bytes.len() > head::MAX_BYTES {
                    parsing::Rejection::Close(canned::PAYLOAD_TOO_LARGE)
                } else if line::try_partial(bytes).is_err() {
                    parsing::Rejection::Close(canned::BAD_REQUEST)
                } else {
                    let capacity = match NonZero::new(bytes.len()) {
                        Some(capacity) => capacity,
                        None => NonZero::<usize>::MIN,
                    };
                    match recv::Buffer::try_copy(bytes, capacity) {
                        Ok(source) => {
                            self.pending_line(source);
                            return ControlFlow::Break(unsafe {
                                turn.pause_head(self, input, native, life, id)
                            });
                        }
                        Err(cause) => {
                            parsing::Rejection::Failed(Failure::Input(InputError::Storage(cause)))
                        }
                    }
                }
            }
            Err(_) => parsing::Rejection::Close(canned::BAD_REQUEST),
        };
        ControlFlow::Break(unsafe { turn.reject_line(self, input, reason, native, life, id) })
    }
}

fn fragment<'a, 'd>(prior: &[u8], input: &'a [u8]) -> Result<&'a [u8], parsing::Rejection<'d>> {
    use crate::wire::parsing::Rejection;
    let end = if prior.last() == Some(&b'\r') {
        1
    } else {
        let bounded = &input[..input.len().min(head::MAX_BYTES.saturating_sub(prior.len()))];
        match scan::Match::find(b'\r', bounded) {
            Some(found) => found.start() + 2,
            None => input.len(),
        }
    };
    if prior.len().saturating_add(end) > head::MAX_BYTES {
        return Err(Rejection::Close(canned::PAYLOAD_TOO_LARGE));
    }
    Ok(&input[..end.min(input.len())])
}

fn extend<'d>(source: &mut recv::Buffer, fragment: &[u8]) -> Result<bool, parsing::Rejection<'d>> {
    use crate::wire::parsing::Rejection;
    source
        .write_slice(fragment)
        .map_err(|cause| Rejection::Failed(Failure::Input(InputError::Storage(cause))))?;
    match source.as_ref() {
        [.., b'\r', b'\n'] => Ok(true),
        [.., b'\r', _] => Err(Rejection::Close(canned::BAD_REQUEST)),
        _ => Ok(false),
    }
}

fn reject<'d, C: Copy, L: sequence::Mode<C>, const HEAD: bool>(
    life: &mut L,
    exchange: exchange::Id<C, u64>,
    reason: parsing::Rejection<'d>,
    deferred: &mut Option<fixed::Body<'d>>,
) {
    if HEAD {
        life.reject(exchange);
    } else {
        exchange.retire(life, life::Outcome::Rejected);
    }
    *deferred = Some(match reason {
        parsing::Rejection::Close(reason) => reason,
        parsing::Rejection::Failed(cause) => {
            life.diagnostic(&cause);
            cause.body()
        }
    });
}

fn copied<C: Copy, L: sequence::Mode<C>>(
    life: &mut L,
    exchange: exchange::Id<C, u64>,
    fact: Record,
) -> usize {
    match fact {
        Record::Copied(copy) => {
            life.observe(life::Event::ResponseBodyCopied {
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

fn commit_inline<C: Copy, L: sequence::Mode<C>>(
    life: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<C, u64>,
    capture: &mut L::Response,
) {
    let Some(record) = <L::Response as Capture<Sync>>::record(capture) else {
        return;
    };
    let written = copied(life, exchange, mem::take(record));
    life.commit_link(
        session,
        exchange,
        written,
        hold::Charge::default(),
        hold::Charge::default(),
    );
}

fn commit_fixed<C: Copy, L: sequence::Mode<C>>(
    life: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<C, u64>,
    capture: &mut L::Response,
    body: &fixed::Body<'_>,
) {
    let Some(record) = <L::Response as Capture<Sync>>::record(capture) else {
        return;
    };
    copied(life, exchange, mem::take(record));
    life.commit_link(
        session,
        exchange,
        body.len(),
        hold::Charge::default(),
        hold::Charge::default(),
    );
}

fn publish<'a, 'w, 'd: 'a + 'w, ID, W, B, K, M, G, S, L>(
    native: slot::Occupied<
        '_,
        Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G, S, true>,
    >,
    life: &mut L,
    session: &mut L::Session,
    id: conn::Id<'d, ID>,
    connect: Connection,
) -> Result<(), body::Failure>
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
    let sent = life.staged_tag(session, id);
    let tag = sent.unwrap_or_default();
    if let Err(cause) = Output::try_publish(native, tag, connect.into()) {
        if let Some(tag) = sent
            && let Some((exchange, charge)) = life.transport(id, tag)
        {
            life.unstage(session, exchange, charge);
        }
        return Err(cause);
    }
    if let Some(tag) = sent
        && let Some((exchange, charge)) = life.transport(id, tag)
    {
        life.accept(session, exchange, charge);
    }
    Ok(())
}

fn receive_raw<'w, 'd, ID, W, B, K, M, D>(
    raw: &mut machine::Machine<'d, D>,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, B>, K, M>,
    head: &scoped::Head<'_, 'w, 'd, W>,
    driver: &mut driver::Local<'d>,
    scratch: &mut Vec<u8>,
) -> Outcome
where
    'd: 'w,
    D: duplex::Session<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy + Default + 'd,
    M: exec::Mode,
    for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
{
    use dope::manifold::app::receive::Failure;

    if matches!(raw.hold(), machine::Hold::Held) {
        return Outcome::CloseAfter;
    }
    let slot = match raw.input() {
        machine::Access::Vacant(slot) => slot,
        machine::Access::Blocked => return Outcome::Failed(Failure::Contract),
    };
    let input = View::new(head.input());
    let mut shared = MaybeUninit::<storage::Shared<resident::State<'d>>>::uninit();
    if let Err(error) =
        <receive::Chunk<'w, 'd, W, mode::Disabled> as hold::raw::Retain<'d>>::try_retain(
            input,
            head.budget(),
            &mut shared,
        )
    {
        return Outcome::Failed(Failure::Hold(error));
    }
    // SAFETY: Retain initialized this exact place with the unchanged selected extent.
    let shared = unsafe { shared.assume_init() };
    // SAFETY: Head admits this current contiguous view as nonempty; Retain preserves its length.
    slot.commit(segments::raw::Data::from(unsafe {
        buffer::raw::Source::nonempty(shared)
    }));
    flush_raw(raw, ctx, driver, scratch)
}

fn flush_raw<'w, 'd, ID, W, B, K, M, D>(
    raw: &mut machine::Machine<'d, D>,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, B>, K, M>,
    driver: &mut driver::Local<'d>,
    scratch: &mut Vec<u8>,
) -> Outcome
where
    'd: 'w,
    D: duplex::Session<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy + Default + 'd,
    M: exec::Mode,
    for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
{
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
        let mut backing = MaybeUninit::uninit();
        let mut native = match ctx.try_output(driver, &mut backing) {
            Ok(native) => native,
            Err(error::Admission::Deferred(_)) => return Outcome::Continue,
            Err(error::Admission::Closed) => return Outcome::CloseAfter,
            Err(error::Admission::Rejected(cause)) => break 'admit cause,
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
                            let output: Content<'d, B> = Content::Retained(source.into());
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
    ctx.reject_write(body::Failure::Capacity(cause));
    Outcome::CloseAfter
}

fn finish_raw<'w, 'd, ID, W, B, K, M, D>(
    raw: &mut machine::Machine<'d, D>,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, B>, K, M>,
    driver: &mut driver::Local<'d>,
    scratch: &mut Vec<u8>,
) -> Drain
where
    'd: 'w,
    D: duplex::Session<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy + Default + 'd,
    M: exec::Mode,
    for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
{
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
    raw: &mut machine::Machine<'d, D>,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, B>, K, M>,
    driver: &mut driver::Local<'d>,
    scratch: &mut Vec<u8>,
) where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy + Default + 'd,
    M: exec::Mode,
    D: duplex::Session<'d>,
    for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
{
    if ctx.is_closing() {
        finish_raw(raw, ctx, driver, scratch);
    } else {
        match flush_raw(raw, ctx, driver, scratch) {
            Outcome::Continue => {}
            Outcome::CloseAfter | Outcome::Failed(_) => ctx.close_after(),
        }
    }
}

impl<'d, R, A, S, T, Duplex: duplex::Session<'d>> Conn<'d, R, A, S, T>
where
    T: Engine<'d, Live = machine::Machine<'d, Duplex>>,
{
    pub fn close_gate(&self) -> CloseGate
    where
        R: Request,
        A: raw::Activity,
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
                        // SAFETY: Snapshot::into_shared issues Some only for this nonempty suffix.
                        let tail = unsafe { buffer::raw::Source::nonempty(tail) };
                        slot.commit(segments::raw::Data::from(storage::NonEmpty::<
                            storage::Shared<resident::State<'d>>,
                        >::from(
                            tail
                        )));
                    }
                    machine::Access::Blocked => {
                        ctx.close_after();
                        return machine::Progress::Idle;
                    }
                }
            }
            raw.progress()
        } else {
            match self.transitions.raw() {
                Ok(raw) => raw.progress(),
                Err(switch::Mode::Http | switch::Mode::Switching(_)) => return machine::Progress::Idle,
            }
        }
    }
}

type Empty<'out, 'a, 'w, 'd, ID, W, B, K, M> = slot::Occupied<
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

type Full<'out, 'a, 'w, 'd, ID, W, B, K, M, C = MaybeUninit<Charge>> = slot::Occupied<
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

impl<'d, R: Request, A: raw::Activity, S, T, Duplex: duplex::Session<'d>> Conn<'d, R, A, S, T>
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
        mut scratch: [&mut Vec<u8>; N],
    ) where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: deadline::Mode<'d, ID, Session = S, TransportTag: 'd>,
        D: raw::Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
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
                    if self.response.reason.is_some() || self.can_resume() {
                        self.send(app, life, *clock, ctx, driver, true)
                    } else {
                        self.activate(app, life, *clock, ctx, driver, true);
                        Progress::default()
                    }
                }
            }
        } else if matches!(self.transitions.mode(), switch::Mode::Raw(_)) {
            Progress::default()
        } else {
            self.send(app, life, *clock, ctx, driver, false)
        };
        let deadline = life.finish(id, now, progress.head, progress.body);
        if let Err(cause) = deadline.try_apply(ctx, now) {
            ctx.reject_deadline(cause);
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
        D: raw::Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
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
                        let budget = head.budget();
                        let input = match View::new(input).try_get(range) {
                            Ok(input) => input,
                            Err(error) => {
                                break 'receive Outcome::Failed(Failure::Hold(hold::Error::Range(
                                    error,
                                )));
                            }
                        };
                        let raw = match self.transitions.staged_mut() {
                            Ok(raw) => raw,
                            Err(switch::Mode::Http | switch::Mode::Raw(_)) => {
                                break 'receive Outcome::CloseAfter;
                            }
                        };
                        let slot = match raw.input() {
                            machine::Access::Vacant(slot) => slot,
                            machine::Access::Blocked => break 'receive Outcome::CloseAfter,
                        };
                        let choice = hold::Policy::share().can_share(input.len(), &input);
                        let mut shared =
                            MaybeUninit::<storage::Shared<resident::State<'d>>>::uninit();
                        let retained = if choice {
                            <receive::Chunk<'w, 'd, W, mode::Disabled> as hold::raw::Retain<
                                'd,
                            >>::try_retain(input, budget, &mut shared)
                        } else {
                            <receive::Chunk<'w, 'd, W, mode::Disabled> as hold::raw::Retain<
                                'd,
                            >>::try_copy(input, budget, &mut shared)
                        };
                        if let Err(error) = retained {
                            break 'receive Outcome::Failed(Failure::Hold(error));
                        }
                        // SAFETY: the selected retention operation initialized this exact original place.
                        let shared = unsafe { shared.assume_init() };
                        if choice {
                            // SAFETY: this exact share policy selects retention iff the selected range is nonempty.
                            slot.commit(segments::raw::Data::from(unsafe {
                                buffer::raw::Source::nonempty(shared)
                            }));
                        } else {
                            drop(shared);
                        }
                        Outcome::Continue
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
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, B>, K, M>,
        driver: &mut driver::Local<'d>,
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
        self.receive.discard = 0;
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
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, B>, K, M>,
        driver: &mut driver::Local<'d>,
        mut scratch: [&mut Vec<u8>; N],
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
        D: raw::Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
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
        D: raw::Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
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

    pub fn activate<'w, ID, W, L, D>(
        &mut self,
        app: Pin<&mut D>,
        life: &mut L,
        clock: &date::Clock,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        driver: &mut driver::Local<'d>,
        polling: bool,
    ) where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: raw::Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
    {
        if !self.response.active.is_active()
            || (!polling && ctx.pending_output() == Pending::Present)
        {
            return;
        }
        let _ = app.poll::<true>(&mut self.response, life, clock, ctx, driver, polling);
    }

    pub fn send<'w, ID, W, L, D>(
        &mut self,
        mut app: Pin<&mut D>,
        life: &mut L,
        clock: &date::Clock,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        driver: &mut driver::Local<'d>,
        polling: bool,
    ) -> Progress
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: raw::Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        if self.response.active.is_active()
            && app
                .as_mut()
                .poll::<false>(&mut self.response, life, clock, ctx, driver, polling)
                .is_break()
        {
            return Progress::default();
        }
        if matches!(self.transitions.mode(), switch::Mode::Switching(_))
            || self.response.send(ctx, driver).is_break()
            || !self.can_resume()
            || self.response.connection != Connection::KeepAlive
        {
            return Progress::default();
        }
        let mut tail = pump::Tail::Empty;
        let (flow, progress) = self.run(app.as_mut(), life, clock, ctx, &[], driver, &mut tail);
        let polling = match flow {
            Flow::Continue => polling,
            Flow::Admitted => true,
            Flow::Closed => return progress,
        };
        self.activate(app, life, clock, ctx, driver, polling);
        progress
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
        D: raw::Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        let id = ctx.id();
        let now = life.begin(driver.driver_ref().clock().now());
        let (flow, progress) = self.run(app.as_mut(), life, clock, ctx, fresh, driver, tail);
        if matches!(flow, Flow::Admitted) {
            self.activate(app, life, clock, ctx, driver, true);
        }
        let root = life.finish(id, now, progress.head, progress.body);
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
        mut app: Pin<&mut D>,
        life: &mut L,
        clock: &date::Clock,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        mut fresh: &[u8],
        driver: &mut driver::Local<'d>,
        tail: &mut pump::Tail<T::Staged>,
    ) -> (Flow, Progress)
    where
        'd: 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: raw::Dispatch<'d, ID, W, L, Request = R, Activity = A, Switch = T>,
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
                if self.response.active.is_active() {
                    break 'prepare recv::append(&mut self.recv, pump::Operation::Task, fresh);
                }
                if matches!(self.response.connection, Connection::Close)
                    || self.response.reason.is_some()
                {
                    self.receive.discard -= fresh.len().min(self.receive.discard);
                    return (Flow::Continue, Progress::default());
                }
                if self.receive.discard != 0 {
                    let take = fresh.len().min(self.receive.discard);
                    let (_, rest) = fresh.split_at(take);
                    match recv::append(&mut self.recv, pump::Operation::Append, rest) {
                        Ok(()) => {
                            self.receive.discard -= take;
                            if !rest.is_empty() {
                                fresh = &[];
                                break 'preflight;
                            }
                            let progress = if self.receive.discard == 0 {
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
                    life.diagnostic(&Failure::Pump(error));
                    ctx.close_after();
                    (Flow::Closed, Progress::default())
                }
            };
        }
        let id = ctx.id();
        let cause = 'admit: {
            let mut backing = MaybeUninit::uninit();
            let mut native = match ctx.try_output(driver, &mut backing) {
                Ok(native) => native,
                Err(cause) => break 'admit cause,
            };
            let mut input = if self.recv.is_empty() {
                Cursor::Borrowed((&mut self.recv, fresh))
            } else {
                if let Err(error) = recv::append(&mut self.recv, pump::Operation::Prepare, fresh) {
                    Output::close_after(native);
                    life.diagnostic(&Failure::Pump(error));
                    return (Flow::Closed, Progress::default());
                }
                Cursor::Buffered(&mut self.recv)
            };
            let mut turn = raw::Turn {
                receive: &mut self.receive,
                writer: raw::Writer {
                    capture: L::Response::default(),
                    connection: self.response.connection,
                    output: &mut self.response,
                    checkpoint: 0,
                },
                transitions: &mut self.transitions,
                tail,
                origin: fresh.len(),
                remaining: 32,
                progress: Progress::default(),
            };
            let result = loop {
                if turn.remaining == 0
                    || native.remaining() < MINIMUM
                    || matches!(turn.writer.connection, Connection::Close)
                    || (input.as_ref().is_empty() && !self.state.has_work())
                {
                    break unsafe { turn.idle(&self.state, &mut input, native, life, id) };
                }
                turn.remaining -= 1;
                turn.progress.head = Head::Ready;
                turn.writer.checkpoint = native.len();
                match app.as_mut().dispatch(
                    &mut input,
                    &mut self.state,
                    &mut turn,
                    life,
                    clock,
                    id,
                    native,
                ) {
                    ControlFlow::Continue(next) => native = next,
                    ControlFlow::Break(result) => break result,
                }
            };
            let raw::Turn {
                receive,
                writer: raw::Writer {
                    capture: _capture, ..
                },
                tail,
                mut progress,
                ..
            } = turn;
            if receive.discard != 0 || self.state.has_input() {
                progress.head = Head::Body;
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
                    life.diagnostic(&Failure::Pump(error));
                    return (Flow::Closed, Progress::default());
                }
            };
            if let Some(prefix) = discard::Prefix::try_new(receive.discard)
                && matches!(ctx.try_discard(prefix), discard::Start::Started)
            {
                receive.discard = 0;
            }
            return (flow, progress);
        };
        match cause {
            error::Admission::Deferred(_) => {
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
                        life.diagnostic(&Failure::Pump(error));
                        ctx.close_after();
                        (Flow::Closed, Progress::new(progress.head, Body::None))
                    }
                };
            }
            error::Admission::Closed => return (Flow::Closed, Progress::default()),
            error::Admission::Rejected(cause) => {
                ctx.reject_write(body::Failure::Capacity(cause));
                return (Flow::Closed, Progress::default());
            }
        }
    }
}

fn retire<K: Copy, L: sequence::Mode<K>, S>(
    life: &mut L,
    exchange: exchange::Id<K, u64>,
    capture: &mut L::Response,
    source: S,
) {
    exchange.retire(life, life::Outcome::Completed);
    drop(source);
    *capture = Default::default();
}
