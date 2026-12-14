use crate::{
    block::Plan,
    conn::{event, machine::streams},
    frame::numbers,
    server::{
        Selected, Vacant,
        task::{input::write, response::Output, run},
    },
};
use sark_core::{
    http::{
        field::date::{self, Value as _},
        payload::response::status::{Code, Source as _},
    },
    life::{self, exchange},
    manifold::{
        deadline::{control::Transitions, timeline::Transition},
        schedule::{ControlTurn, Records, WorkClass},
        stream::Boundary,
    },
};
use std::{convert::Infallible, mem::MaybeUninit, ops::ControlFlow, time::Instant};

pub(in crate::server) fn install<'d, I, C: Copy, M, const N: usize, const TASK: bool>(
    root: Vacant<'_, I, N>,
    code: Code,
    blocked: bool,
    mode: &mut M,
) where
    I: run::Incoming<'d>,
    M: life::Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
{
    let key = root.key();
    root.insert(I::status(code))
        .move_to_back(WorkClass::Control.egress_lane(blocked));
    if TASK && let Some(observer) = mode.observer() {
        Transitions::transition(observer, key, Transition::ResponseReady);
    }
}

pub(in crate::server) fn queue<'d, I, C: Copy, M, const N: usize, const TASK: bool>(
    requests: &mut Records<crate::Key, I, N>,
    carrier: streams::Egress<'_, 'd, Plan>,
    key: crate::Key,
    limit: usize,
    code: Code,
    mode: &mut M,
) -> Result<(), numbers::ErrorCode>
where
    I: run::Incoming<'d>,
    M: life::Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
{
    let Ok(root) = requests.try_vacant(key) else {
        return Err(numbers::ErrorCode::InternalError);
    };
    install::<_, C, _, N, TASK>(root, code, carrier.protocol().queued() >= limit, mode);
    Ok(())
}

pub(in crate::server) fn admitted<'d, I, E, C: Copy, M, P, const N: usize, const TASK: bool>(
    row: Selected<'_, I, N>,
    code: Code,
    clock: (&date::Sampled, Instant),
    carrier: streams::Idle<streams::Egress<'_, 'd, Plan>>,
    owner: C,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: run::Incoming<'d>,
    E: event::Evidence,
    M: life::Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
    P: run::Diagnostics<C, M, E, TASK>,
{
    let key = row.key();
    let call = exchange::Id::new(owner, key);
    let writer = match carrier.writer(key) {
        Ok(writer) => writer,
        Err(error) => {
            row.retire();
            let error = report.failure(mode, call, error);
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            drop(error);
            return ControlTurn::idle();
        }
    };
    let (_, fields) = Code::fields(code, (), date::Stamp::at(clock.0, clock.1));
    let prepared = match writer.prepare::<true, _>(fields, Boundary::End) {
        Ok(prepared) => prepared,
        Err((writer, error)) => {
            let class = error.class();
            if class.is_pressure() {
                return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
            }
            row.retire();
            let code = class.code();
            let error = report.failure(mode, call, error);
            report.retired(mode, owner, writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            drop(error);
            return ControlTurn::idle();
        }
    };
    let mut place = MaybeUninit::uninit();
    let output = Output::empty(&mut place, row, life::Outcome::Rejected);
    let (writer, progress) = prepared.commit();
    write::head::<_, E, _, _, _, Infallible, N, _, false, TASK>(
        output,
        writer,
        progress,
        run::Exchange { call, mode, report },
        ControlFlow::Break(life::Outcome::Rejected),
    )
}
