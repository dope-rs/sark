use crate::{
    switch::{self, Engine},
    wire,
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
            wire::{Spec, receive::scoped},
        },
    },
    net::link::egress::data,
};
use o3::buffer::{View, hold};
use sark_core::{
    duplex::{self, machine},
    manifold::Content,
    request::Projection,
    route::{Project, Schema},
};
use sark_http::request;
use std::{
    mem::MaybeUninit,
    ops::{ControlFlow, Range},
};

pub(in crate::session) mod raw;

pub(super) fn open<'value, 'env, 'd: 'env, R, State, O, V>(
    parsed: &<<R::Request as Schema>::Head as Projection<R::Request>>::Data<O>,
    value: &'value mut V,
    app: &'env State,
) -> Result<R::Session, wire::Failure>
where
    R: duplex::Route<'env, State, Session: duplex::Session<'d>>,
    O: request::Source,
    R::Request: Project<'d, &'value mut V>,
{
    let input = match <R::Request as Project<'d, &'value mut V>>::try_view::<O>(parsed, value) {
        Ok(input) => input,
        Err(error) => {
            return Err(wire::Failure::Route(<R::Request as Project<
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
    W: Spec + 'w,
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
    match raw::retain(slot, head, Some(input)) {
        Ok(()) => Outcome::Continue,
        Err(error) => Outcome::Failed(Failure::Hold(error)),
    }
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
    W: Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy + Default + 'd,
    M: exec::Mode,
    for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
{
    let raw = match raw.egress(scratch) {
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
    W: Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy + Default + 'd,
    M: exec::Mode,
    for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
{
    match raw.finish() {
        Ok(()) | Err(machine::FinishError::Finished) => {}
        Err(machine::FinishError::Closed) => return Drain::Complete,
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
