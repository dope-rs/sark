use crate::{
    block::Plan,
    conn::{event, machine::streams},
    frame::numbers,
    server::{
        Vacant, lane,
        response::{Count, Head, encode},
        task::{Connection, identify, run},
    },
};
use o3::mem::slot;
use sark_core::{
    body::{self, credit},
    http::{owner::cause, payload::response::dispatch},
    life::{self, Mode as _, exchange},
    manifold::{
        deadline::{control::Transitions, timeline::Transition},
        schedule::{Wait, WorkClass},
        task::response::State,
    },
};
use std::{convert::Infallible, mem::MaybeUninit, ops::ControlFlow};

pub(in crate::server) trait Reject: Sized {
    fn release<C: Copy, M: life::Mode<C, crate::Key>>(
        self,
        _: &mut M,
        _: exchange::Id<C, crate::Key>,
    ) -> Result<(), credit::Error> {
        Ok(())
    }
}

impl Reject for () {}

impl Reject for event::Buf<'_> {}

impl<B: body::Release, O: credit::Origin> Reject
    for (credit::Loan<B, O>, &mut credit::Ledger<'_, O>)
{
    fn release<C: Copy, M: life::Mode<C, crate::Key>>(
        self,
        mode: &mut M,
        call: exchange::Id<C, crate::Key>,
    ) -> Result<(), credit::Error> {
        self.0.release().try_abandon(self.1, &mut mode.body(call))
    }
}

pub(super) struct Denial<'row, 'a, 'd, I> {
    row: Vacant<'row, I>,
    output: slot::Occupied<'row, Head<'d>>,
    prepared: Result<streams::Writer<'a, 'd, Plan, true>, crate::conn::Error>,
}

pub(super) fn emit<'row, 'a, 'reply, 'd: 'reply, R, I, X>(
    reply: R,
    row: Vacant<'row, I>,
    carrier: &'a mut Connection<'d, X::Fields, X::Evidence>,
    turn: &run::Turn<'_, '_, 'd, X>,
    place: &'row mut MaybeUninit<Head<'d>>,
) -> Denial<'row, 'a, 'd, I>
where
    R: dispatch::Emit<'reply, 'd, (), Infallible, Kind = dispatch::Sync, Stream = dispatch::Never>,
    X: lane::Plan<'d>,
{
    let mut output = slot::Vacant::new(place).insert(Head::new(
        State::Complete(life::Outcome::Rejected),
        Count::Settled,
    ));
    let encoder = encode::Encoder::<X, (), ()>::new(
        (carrier.egress(), row.key()),
        output.get_mut(),
        None,
        (),
        turn.clock,
        turn.now.into(),
    );
    let prepared = match R::consume(reply, encoder) {
        Ok(Ok((prepared, _))) => Ok(prepared),
        Ok(Err((_, error))) | Err(error) => Err(error),
    };
    Denial {
        row,
        output,
        prepared,
    }
}

pub(super) fn denied<'d, I, X>(
    Denial {
        row,
        output,
        prepared,
    }: Denial<'_, '_, 'd, I>,
    body: impl Reject,
    turn: &mut run::Turn<'_, '_, 'd, X>,
) -> ControlFlow<numbers::ErrorCode>
where
    I: run::Incoming<'d>,
    X: lane::Plan<'d>,
    X::Report: run::Diagnostics<X::Conn, X::Mode, X::Evidence, true>,
{
    use run::Diagnostics;
    let mode = &mut *turn.mode;
    let report = &mut *turn.report;
    let call = identify(turn.owner, row.key());
    let (mut writer, progress) = 'committed: {
        let error = match prepared {
            Ok(prepared) => {
                let (writer, result) = prepared.commit();
                match result {
                    Ok(progress) => break 'committed (writer, progress),
                    Err(error) => error,
                }
            }
            Err(error) => error,
        };
        drop(output);
        let code = error.code();
        drop(report.failure(mode, call, error));
        let released = body.release(mode, call);
        return ControlFlow::Break(match released {
            Ok(()) => code,
            Err(error) => numbers::ErrorCode::CODES.credit(&error),
        });
    };
    if let Err(error) = body.release(mode, call) {
        drop(output);
        if progress.is_break() {
            let _ = writer.clear();
        }
        return ControlFlow::Break(numbers::ErrorCode::CODES.credit(&error));
    }
    if let Some(observer) = mode.observer() {
        Transitions::transition(observer, call.stream(), Transition::ResponseReady);
    }
    match progress {
        ControlFlow::Break(_) => {
            row.insert(I::head(output.into_inner()))
                .move_to_back(WorkClass::Control.blocked_lane(Some(Wait::Egress)));
        }
        ControlFlow::Continue(_) => {
            if output.pending.is_empty() {
                output.observe::<true, _, _>(mode, call);
                writer.finish();
                drop(output);
                call.retire(mode, life::Outcome::Rejected);
            } else {
                output.observe::<false, _, _>(mode, call);
                let output = output.into_inner();
                row.insert(I::body(output.pending, output.state))
                    .move_to_back(WorkClass::Data.ready_lane());
            }
        }
    }
    ControlFlow::Continue(())
}

pub(in crate::server) fn close<C: Copy, M: life::Mode<C, crate::Key>, const TASK: bool>(
    mut carrier: streams::Egress<'_, '_, Plan>,
    call: exchange::Id<C, crate::Key>,
    code: numbers::ErrorCode,
    mode: &mut M,
) {
    if TASK {
        if let Some(retired) = carrier.retire(call.stream(), code) {
            retired.release(mode, call.connection(), cause::Staging::Reset);
        }
        call.retire(mode, life::Outcome::Rejected);
    } else {
        carrier.cancel(call.stream(), code);
    }
}
