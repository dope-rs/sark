use crate::{
    pump,
    server::deadline,
    session::{self, Empty, output},
    switch::{self, Engine},
    wire::{parsing::Rejection, response::Context},
};
use dope::{
    core::driver::{self, route::Identity},
    manifold::{
        app::receive::{Failure, Outcome},
        network::{
            conn::egress::{self, Pending, exec, reserve},
            listener::{
                conn::{
                    self,
                    write::{self, HEADER_CAPACITY, error},
                },
                handler::Drain,
            },
            wire::{
                self,
                receive::{self, mode, scoped},
            },
        },
    },
    net::link::egress::data,
};
use o3::buffer::{self, View, hold, resident, segments, storage, write::Sink};
use sark_core::{
    duplex::{self, machine},
    life::{self, exchange, sequence},
    manifold::Content,
    request::Projection,
    route::{Project, Schema},
};
use sark_http::{h1::switch::Kind, payload::fixed, request};
use std::{
    mem::MaybeUninit,
    ops::{ControlFlow, Range},
};

/// # Safety
/// All selected request-field loans have ended before state is observed.
pub(super) unsafe fn connect<
    'env,
    'out,
    'a,
    'w,
    'd,
    const HEAD: bool,
    const FAMILY: usize,
    const OP: usize,
    ID,
    W,
    L,
    D,
    Source,
>(
    outcome: Result<<D::Route as duplex::Route<'env, D::State>>::Session, crate::wire::Failure>,
    state: *mut D::Request,
    turn: &mut session::raw::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    id: conn::Id<'d, ID>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    response: Context,
    consumed: usize,
    source: Source,
    mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    session::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: session::raw::Head<'env, 'd, ID, W, L, OP>,
    D::Route: duplex::Route<'env, D::State>,
    D: duplex::Construct<<D::Route as duplex::Route<'env, D::State>>::Session, FAMILY>,
    <D as duplex::Construct<<D::Route as duplex::Route<'env, D::State>>::Session, FAMILY>>::Output:
        duplex::Session<'d>,
    D::Switch: switch::Engine<
            'd,
            Raw = machine::Machine<
                'd,
                <D as duplex::Construct<
                    <D::Route as duplex::Route<'env, D::State>>::Session,
                    FAMILY,
                >>::Output,
            >,
        >,
{
    let raw = match outcome {
        Ok(session) => machine::Machine::new(D::construct(session)),
        Err(error) => {
            drop(source);
            if HEAD {
                return ControlFlow::Break(unsafe {
                    turn.reject(
                        state,
                        input,
                        life,
                        id,
                        exchange,
                        (),
                        Rejection::Failed(error),
                        native,
                    )
                });
            }
            session::reject::<_, _, false>(
                life,
                exchange,
                Rejection::Failed(error),
                &mut turn.writer.output.reason,
            );
            turn.writer.rewind(&mut native);
            return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
        }
    };
    ControlFlow::Break(unsafe {
        stage::<HEAD, false, D::Request, D::Activity, D::Switch, ID, W, D::Frame, D::Mode, L, _>(
            state, turn, input, life, id, exchange, response, consumed, source, raw, native,
        )
    })
}

pub(super) unsafe fn stage<
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    const HEAD: bool,
    const UPGRADE: bool,
    Root,
    Activity,
    Switch,
    ID,
    W,
    F,
    M,
    L,
    S,
>(
    state: *mut Root,
    turn: &mut session::raw::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    id: conn::Id<'d, ID>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    response: Context,
    consumed: usize,
    source: S,
    raw: Switch::Raw,
    mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
) -> session::Completion
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: session::Request,
    Activity: output::Activity,
    Switch: switch::Engine<'d>,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    drop(source);
    if HEAD {
        life.observe(life::Event::InputFinished(exchange));
    }
    life.commit(
        &mut turn.writer.output.session,
        exchange,
        0,
        Default::default(),
    );
    exchange.retire(life, life::Outcome::Completed);
    let advanced = input.advance(consumed);
    turn.receive.ranges.clear();
    if let Err(error) = advanced {
        let error = crate::wire::Failure::Input(error);
        life.diagnostic(&error);
        turn.writer.output.reason = Some(error.body());
        drop(raw);
        turn.writer.rewind(&mut native);
        return unsafe { turn.idle(state, input, native, life, id) };
    }
    let kind = if UPGRADE {
        Kind::Upgrade
    } else {
        Kind::Connect
    };
    let staged = match turn
        .transitions
        .try_stage(switch::Transition::new(kind, raw))
    {
        Ok(staged) => staged,
        Err(error) => {
            let reason = pump::Reject::Switch {
                actual: error.mode(),
                attempted: error.attempted(),
            };
            drop(error);
            turn.writer.rewind(&mut native);
            return turn.switched(input, native, Err(reason));
        }
    };
    turn.writer.capture = Default::default();
    if !UPGRADE {
        let body = fixed::Body::new(response.version().connect());
        if Sink::write_slice(&mut native.get_mut().header(), body.as_slice()).is_err() {
            let native = write::raw::Output::stage(native, body);
            turn.settle(input, Some(staged))?;
            return Ok(session::publish(
                native,
                life,
                &mut turn.writer.output.session,
                id,
                turn.writer.connection,
            )
            .map(|()| session::Flow::Continue));
        }
    }
    turn.switched(input, native, Ok(staged))
}

pub(super) fn open<'value, 'env, 'd: 'env, R, State, O, V>(
    parsed: &<<R::Request as Schema>::Head as Projection<R::Request>>::Data<O>,
    value: &'value mut V,
    app: &'env State,
) -> Result<R::Session, crate::wire::Failure>
where
    R: duplex::Route<'env, State, Session: duplex::Session<'d>>,
    O: request::Source,
    R::Request: Project<'d, &'value mut V>,
{
    let input = match <R::Request as Project<'d, &'value mut V>>::try_view::<O>(parsed, value) {
        Ok(input) => input,
        Err(error) => {
            return Err(crate::wire::Failure::Route(<R::Request as Project<
                'd,
                &'value mut V,
            >>::reject(error)));
        }
    };
    Ok(R::open::<O, &'value mut V, ()>(input, app))
}

pub(super) fn handoff<'w, 'd: 'w, D, W, T>(
    engine: &mut T,
    head: &scoped::Head<'_, 'w, 'd, W>,
    range: Range<usize>,
) -> Outcome
where
    W: wire::Spec + 'w,
    D: duplex::Session<'d>,
    T: Engine<'d, Live = machine::Machine<'d, D>>,
{
    let input = match View::new(head.input()).try_get(range) {
        Ok(input) => input,
        Err(error) => return Outcome::Failed(Failure::Hold(hold::Error::Range(error))),
    };
    let raw = match engine.staged_mut() {
        Ok(raw) => raw,
        Err(switch::Mode::Http | switch::Mode::Raw(_)) => return Outcome::CloseAfter,
    };
    let slot = match raw.input() {
        machine::Access::Vacant(slot) => slot,
        machine::Access::Blocked => return Outcome::CloseAfter,
    };
    match retain(slot, head, Some(input)) {
        Ok(()) => Outcome::Continue,
        Err(error) => Outcome::Failed(Failure::Hold(error)),
    }
}

pub(super) fn retain<'w, 'd: 'w, D, W>(
    slot: machine::Input<'_, 'd, D>,
    head: &scoped::Head<'_, 'w, 'd, W>,
    suffix: Option<View<'_, receive::Chunk<'w, 'd, W, mode::Disabled>>>,
) -> Result<(), hold::Error>
where
    W: wire::Spec + 'w,
    D: duplex::Session<'d>,
{
    let mut place = MaybeUninit::<storage::Shared<resident::State<'d>>>::uninit();
    let input = match suffix {
        None => View::new(head.input()),
        Some(view) if view.is_empty() => {
            hold::raw::Retain::try_copy(view, head.budget(), &mut place)?;
            // SAFETY: try_copy initialized the empty owner; the machine keeps its vacant slot.
            unsafe { place.assume_init_drop() };
            return Ok(());
        }
        Some(view) => view,
    };
    hold::raw::Retain::try_retain(input, head.budget(), &mut place)?;
    // SAFETY: Head admits nonempty input; the suffix arm excludes empty views. Retain preserves that exact extent.
    let shared = unsafe { buffer::raw::Source::nonempty(place.assume_init()) };
    slot.commit(segments::raw::Data::from(shared));
    Ok(())
}

pub(super) fn flush<'w, 'd, ID, W, B, K, M, D>(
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
                    ctx.control().wake_target().wake();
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
        let mut native = match write::raw::Output::try_new(ctx, driver, &mut backing) {
            Ok(native) => native,
            Err(error::Admission::Deferred(_)) => return Outcome::Continue,
            Err(error::Admission::Closed) => return Outcome::CloseAfter,
            Err(error::Admission::Rejected(cause)) => {
                break 'admit egress::Failure::Capacity(cause);
            }
        };
        let after = 'written: {
            let (end, after) = {
                let mut writer = native.get_mut().header();
                match raw.prepare(writer.stage(), scratch) {
                    Ok(None) => (write::End::Open, machine::After::Idle),
                    Err(
                        machine::Violation::OutputAfterFinish | machine::Violation::PrefixPending,
                    ) => (write::End::Close, machine::After::Idle),
                    Ok(Some(mut emission)) => {
                        let end = match emission.end() {
                            machine::End::Open => write::End::Open,
                            machine::End::FinishOutput => write::End::Shutdown,
                            machine::End::FinishSession => write::End::Close,
                        };
                        if let Some(source) = emission.output().take() {
                            let output: Content<'d, B> = Content::Retained(source.into());
                            let tag = K::default();
                            let after = emission.commit();
                            drop(writer);
                            let native = write::raw::Output::stage(native, output);
                            if let Err(cause) = write::raw::Output::try_publish(native, tag, end) {
                                break 'admit cause;
                            }
                            break 'written after;
                        }
                        (end, emission.commit())
                    }
                }
            };
            write::raw::Output::finish(native, end);
            after
        };
        return match after {
            machine::After::Idle | machine::After::Finished => Outcome::Continue,
            machine::After::Turn => {
                ctx.control().wake_target().wake();
                Outcome::Continue
            }
        };
    };
    ctx.reject(conn::Failure::Write(cause));
    Outcome::CloseAfter
}

pub(super) fn finish<'w, 'd, ID, W, B, K, M, D>(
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
    match flush(raw, ctx, driver, scratch) {
        Outcome::Continue => {}
        Outcome::CloseAfter | Outcome::Failed(_) => return Drain::Complete,
    }
    match raw.hold() {
        machine::Hold::Held => Drain::Pending,
        machine::Hold::Released => match ctx.pending() {
            Pending::Present => Drain::Pending,
            Pending::Absent => Drain::Complete,
        },
    }
}
