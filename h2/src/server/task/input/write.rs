use crate::{
    block::Plan,
    conn::{self, event, machine::streams, outputs::Full},
    server::{
        response::Count,
        task::{response, run},
    },
};
use o3::depot::map::keyed::exact::phase::Vacant;
use sark_core::{
    life::{self, owners},
    manifold::{
        deadline::control::Transitions,
        schedule::{ControlTurn, DataTurn, WorkClass},
        stream::Boundary,
    },
};
use std::{convert::Infallible, ops::ControlFlow};

type Staged = Option<ControlFlow<conn::DataBlock, conn::Sent>>;
type Prepared<'a, 'd, S> =
    Result<(streams::Writer<'a, 'd, Plan, true>, S), (streams::Writer<'a, 'd, Plan>, conn::Error)>;

pub(in crate::server) fn head<
    'row,
    'd,
    I,
    E,
    C: Copy,
    M,
    P,
    T,
    const N: usize,
    Stage: response::Source<'row, 'd, I, TAGGED>,
    const TAGGED: bool,
    const TASK: bool,
>(
    mut output: response::Output<'row, 'd, I, N, Stage, true, TAGGED>,
    writer: streams::Writer<'_, 'd, Plan>,
    progress: Result<ControlFlow<Full, Staged>, conn::Error>,
    exchange: run::Exchange<'_, C, M, P>,
    end: ControlFlow<life::Outcome, T>,
) -> ControlTurn<conn::DataBlock>
where
    I: run::Incoming<'d>,
    E: event::Evidence,
    M: life::Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
    P: run::Diagnostics<C, M, E, TASK>,
    T: response::End<'d, C>,
{
    let call = exchange.call;
    let mode = &mut *exchange.mode;
    let report = &mut *exchange.report;
    let staged = match progress {
        Ok(ControlFlow::Break(block)) => {
            return ControlTurn::blocked(block.into()).apply(output.retain());
        }
        Err(error) => {
            drop(output);
            let code = error.code();
            let error = report.failure(mode, call, error);
            if let ControlFlow::Continue(task) = end {
                task.cancel(call, mode);
            }
            report.retired(mode, call.connection(), writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            drop(error);
            return ControlTurn::idle();
        }
        Ok(ControlFlow::Continue(staged)) => staged,
    };
    let current = output.head();
    if staged.is_some() || !current.pending.is_empty() {
        if TASK {
            current.observe::<false, _, _>(mode, call);
        }
        return send::<_, E, _, _, _, _, N, Stage, TAGGED, TASK, true>(
            output.into_body(),
            writer,
            exchange,
            end,
            staged,
        );
    }
    match end {
        ControlFlow::Break(outcome) => {
            let settled = matches!(current.count, Count::Settled);
            writer.finish();
            if TASK {
                current.observe::<true, _, _>(mode, call);
                call.retire(mode, outcome);
            }
            drop(output);
            if TASK && settled {
                ControlTurn::idle()
            } else {
                ControlTurn::complete()
            }
        }
        ControlFlow::Continue(task) => {
            if TASK {
                current.observe::<false, _, _>(mode, call);
            }
            let advanced = task.advance(call.stream(), Boundary::More);
            drop(output);
            if let Err(code) = advanced {
                report.retired(mode, call.connection(), writer.reset::<E>(code));
                call.retire(mode, life::Outcome::Rejected);
            }
            ControlTurn::idle()
        }
    }
}

pub(in crate::server) fn send<
    'row,
    'd,
    I,
    E,
    C: Copy,
    M,
    P,
    T,
    const N: usize,
    Stage: response::Source<'row, 'd, I, TAGGED>,
    const TAGGED: bool,
    const TASK: bool,
    const FROM_HEAD: bool,
>(
    mut output: response::Output<'row, 'd, I, N, Stage, false, TAGGED, FROM_HEAD>,
    mut writer: streams::Writer<'_, 'd, Plan>,
    mut exchange: run::Exchange<'_, C, M, P>,
    end: ControlFlow<life::Outcome, T>,
    staged: Staged,
) -> ControlTurn<conn::DataBlock>
where
    I: run::Incoming<'d>,
    E: event::Evidence,
    M: life::Mode<C, crate::Key>,
    P: run::Diagnostics<C, M, E, TASK>,
    T: response::End<'d, C>,
{
    let call = exchange.call;
    let owner = call.connection();
    let pending = output.pending();
    let boundary = if end.is_break() || pending.is_last() {
        Boundary::End
    } else {
        Boundary::More
    };
    let blocked = match staged {
        Some(ControlFlow::Break(block)) => {
            return ControlTurn::from_step(DataTurn::Blocked(block), WorkClass::Data)
                .apply(output.retain());
        }
        Some(ControlFlow::Continue(sent)) => sent.blocked,
        None => match writer.send_pending::<TASK, _, _>(
            pending,
            boundary,
            &mut owners::Sink::new(exchange.mode, owner),
        ) {
            Ok(sent) => sent.blocked,
            Err(error) => {
                let code = output.discard::<_, _, TASK>(&mut exchange, &error);
                let run::Exchange { mode, report, .. } = exchange;
                let error = report.after(call, error);
                if let ControlFlow::Continue(task) = end {
                    task.cancel(call, mode);
                }
                report.retired(mode, owner, writer.reset::<E>(code));
                if TASK {
                    call.retire(mode, life::Outcome::Rejected);
                }
                drop(error);
                return ControlTurn::from_step(DataTurn::Idle, WorkClass::Data);
            }
        },
    };
    if !pending.is_empty() {
        let step = blocked.map_or(DataTurn::Progress(WorkClass::Data), DataTurn::Blocked);
        return ControlTurn::from_step(step, WorkClass::Data).apply(output.retain());
    }
    let run::Exchange { mode, report, .. } = exchange;
    let outcome = match end {
        ControlFlow::Break(outcome) => outcome,
        ControlFlow::Continue(task) => {
            if let Err(code) = task.advance(call.stream(), boundary) {
                drop(output);
                report.retired(mode, owner, writer.reset::<E>(code));
                call.retire(mode, life::Outcome::Rejected);
                return ControlTurn::from_step(DataTurn::Idle, WorkClass::Data);
            }
            if boundary == Boundary::More {
                drop(output);
                return ControlTurn::from_step(DataTurn::Idle, WorkClass::Data);
            }
            life::Outcome::Completed
        }
    };
    writer.finish();
    drop(output);
    if TASK {
        call.retire(mode, outcome);
    }
    ControlTurn::from_step(DataTurn::Complete, WorkClass::Data)
}

pub(in crate::server::task) fn commit<
    'row,
    'd: 'row,
    I,
    E,
    C: Copy,
    M,
    P,
    A,
    const N: usize,
    const TASK: bool,
>(
    output: response::Output<'row, 'd, I, N, Vacant, true, false>,
    prepared: Prepared<'_, 'd, A>,
    exchange: run::Exchange<'_, C, M, P>,
) -> ControlTurn<conn::DataBlock>
where
    I: run::Incoming<'d>,
    E: event::Evidence,
    M: life::Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
    P: run::Diagnostics<C, M, E, TASK>,
    A: response::Stored<'d, C>,
{
    let (prepared, stored) = match prepared {
        Ok(parts) => parts,
        Err((writer, error)) => {
            return head::<_, E, _, _, _, Infallible, N, _, false, TASK>(
                output,
                writer,
                Err(error),
                exchange,
                ControlFlow::Break(life::Outcome::Completed),
            );
        }
    };
    let end = match stored.into_stream() {
        Ok(Some(stream)) => {
            exchange
                .mode
                .observe(life::Event::TaskAdmitted(exchange.call));
            ControlFlow::Continue(stream)
        }
        Ok(None) => ControlFlow::Break(life::Outcome::Completed),
        Err(cause) => {
            let run::Exchange { call, mode, report } = exchange;
            let writer = prepared.discard();
            drop(output);
            let error = conn::Error::Install(cause);
            let code = error.code();
            let error = report.failure(mode, call, error);
            report.retired(mode, call.connection(), writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Cancelled);
            }
            drop(error);
            return ControlTurn::idle();
        }
    };
    let (writer, progress) = prepared.commit();
    head::<_, E, _, _, _, _, N, _, false, TASK>(output, writer, progress, exchange, end)
}
