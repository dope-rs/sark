use crate::{InlineData, block::Plan};
use crate::{
    conn::{Sent, event, machine::streams, outputs::Full},
    server::{
        app::respond,
        response::Count,
        task::{self, identify, response},
    },
    stream,
};
use o3::{buffer::hold, depot::queue::indexed::lanes::entry};
use sark_core::{
    deadline::control::Transitions,
    life::{self, owners},
    manifold::{
        schedule::{ControlTurn, DataTurn, WorkClass},
        stream::Boundary,
    },
};
use sark_http::owner::{Change, Effect, cause};
use std::ops::ControlFlow;

pub(in crate::server) unsafe fn head<
    'row,
    'd,
    I,
    E,
    C: Copy,
    M,
    P,
    T,
    const N: usize,
    Stage: entry::raw::Phase,
    const TAGGED: bool,
    const TASK: bool,
    const COMMIT: bool,
>(
    mut output: response::raw::Output<'row, 'd, I, N, Stage,true, TAGGED>,
    mut writer: streams::Writer<'_, 'd, Plan>,
    progress: Result<ControlFlow<Full, InlineData>, crate::conn::Error>,
    owner: C,
    end: ControlFlow<life::Outcome, T>,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: task::raw::Incoming<'d>,
    E: event::Evidence,
    M: life::Mode<C, stream::Key, Observer: Transitions<stream::Key>>,
    P: task::raw::Diagnostics<C, M, E, TASK>,
    T: response::raw::End<'d, C>,
{
    let call = identify(owner, output.key());
    let staged = match progress {
        Ok(ControlFlow::Break(block)) => {
            return ControlTurn::blocked(block.into()).apply(output.retain());
        }
        Err(error) => {
            drop(output);
            if COMMIT {
                let _ = writer.clear();
            }
            let code = error.code();
            let error = report.failure(mode, call, error);
            if let ControlFlow::Continue(task) = end {
                unsafe { task.cancel(call, mode) };
            }
            report.retired(mode, owner, writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            drop(error);
            return ControlTurn::idle();
        }
        Ok(ControlFlow::Continue(staged)) => staged,
    };
    if staged.is_some() || !output.head().pending.is_empty() {
        if TASK {
            output.head().observe(mode, call);
        }
        return unsafe {
            send::<_, E, _, _, _, _, N, Stage,false, TASK>(
                output.into_body(),
                writer,
                owner,
                end,
                mode,
                report,
                staged,
            )
        };
    }
    match end {
        ControlFlow::Break(outcome) => {
            let settled = matches!(output.head().count, Count::Settled);
            writer.finish();
            if TASK {
                output.head().observe(mode, call);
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
                output.head().observe(mode, call);
            }
            match unsafe { task.advance(call.stream(), Boundary::More) } {
                Ok(()) => {
                    drop(output);
                    ControlTurn::idle()
                }
                Err((task, code)) => {
                    drop(output);
                    unsafe { task.cancel(call, mode) };
                    report.retired(mode, owner, writer.reset::<E>(code));
                    call.retire(mode, life::Outcome::Rejected);
                    ControlTurn::idle()
                }
            }
        }
    }
}

pub(in crate::server) unsafe fn send<
    'row,
    'd,
    I,
    E,
    C: Copy,
    M,
    P,
    T,
    const N: usize,
    Stage: entry::raw::Phase,
    const TAGGED: bool,
    const TASK: bool,
>(
    mut output: response::raw::Output<'row, 'd, I, N, Stage,false, TAGGED>,
    mut writer: streams::Writer<'_, 'd, Plan>,
    owner: C,
    end: ControlFlow<life::Outcome, T>,
    mode: &mut M,
    report: &mut P,
    staged: InlineData,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: task::raw::Incoming<'d>,
    E: event::Evidence,
    M: life::Mode<C, stream::Key>,
    P: task::raw::Diagnostics<C, M, E, TASK>,
    T: response::raw::End<'d, C>,
{
    let call = identify(owner, output.key());
    let boundary = match &end {
        ControlFlow::Break(_) => Boundary::End,
        ControlFlow::Continue(_)
            if matches!(
                output.pending(),
                crate::server::response::raw::Pending::Last(_)
            ) =>
        {
            Boundary::End
        }
        ControlFlow::Continue(_) => Boundary::More,
    };
    let result = match staged {
        Some(ControlFlow::Break(block)) => Ok(Sent::from(block)),
        Some(ControlFlow::Continue(credit)) => {
            let more = !output.pending().is_empty();
            let boundary = if more { Boundary::More } else { boundary };
            // SAFETY: the same exclusive writer and HEADERS journal issued this DATA grant.
            Ok(unsafe { streams::raw::staged(&mut writer, credit, boundary, more) })
        }
        None => writer.send_pending::<TASK, _, _>(
            output.pending(),
            boundary,
            &mut owners::Sink::new(mode, owner),
        ),
    };
    match result {
        Ok(sent) if !output.pending().is_empty() => {
            let step = sent
                .blocked
                .map_or(DataTurn::Progress(WorkClass::Data), DataTurn::Blocked);
            ControlTurn::from_step(step, WorkClass::Data).apply(output.retain())
        }
        Ok(_) => {
            let outcome = match end {
                ControlFlow::Break(outcome) => outcome,
                ControlFlow::Continue(task) => {
                    if let Err((task, code)) = unsafe { task.advance(call.stream(), boundary) } {
                        drop(output);
                        unsafe { task.cancel(call, mode) };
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
        Err(error) => {
            let code = error.code();
            if TASK {
                respond(mode, call, &error, report);
            }
            let charge = if M::ENABLED {
                output.pending().retention()
            } else {
                hold::Charge::default()
            };
            drop(output);
            if TASK && M::ENABLED {
                owners::Projection::new(mode).apply(Effect::new(
                    call,
                    charge,
                    Change::StagingReleased(cause::Staging::Reset),
                ));
            }
            let error = report.after(call, error);
            if let ControlFlow::Continue(task) = end {
                unsafe { task.cancel(call, mode) };
            }
            report.retired(mode, owner, writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            drop(error);
            ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
        }
    }
}

pub(in crate::server) unsafe fn commit<
    'row,
    'carrier,
    'd,
    I,
    E,
    C: Copy,
    M,
    P,
    A,
    const N: usize,
    Stage: entry::raw::Phase,
    const TAGGED: bool,
    const TASK: bool,
>(
    output: response::raw::Output<'row, 'd, I, N, Stage,true, TAGGED>,
    prepared: streams::Writer<'carrier, 'd, Plan, true>,
    stored: A,
    owner: C,
    outcome: life::Outcome,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: task::raw::Incoming<'d>,
    E: event::Evidence,
    M: life::Mode<C, stream::Key, Observer: Transitions<stream::Key>>,
    P: task::raw::Diagnostics<C, M, E, TASK>,
    A: response::raw::Stored<'d, C>,
{
    let call = identify(owner, output.key());
    let end = match stored.into_stream() {
        Ok(Some(stream)) => {
            mode.observe(life::Event::TaskAdmitted(call));
            ControlFlow::Continue(stream)
        }
        Ok(None) => ControlFlow::Break(outcome),
        Err(code) => {
            let writer = prepared.discard();
            drop(output);
            report.retired(mode, owner, writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            return ControlTurn::idle();
        }
    };
    let (writer, progress) = prepared.commit();
    unsafe {
        head::<_, E, _, _, _, _, N, Stage,TAGGED, TASK, true>(
            output, writer, progress, owner, end, mode, report,
        )
    }
}
