use crate::block::Plan;
use crate::{
    conn::{DataBlock, event, machine::streams},
    server::{
        app::respond,
        response::Count,
        task::{self, identify, response, timers::Transitions},
    },
    stream,
};
use o3::buffer::hold;
use sark_core::{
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
    const LIVE: bool,
    const TAGGED: bool,
    const TASK: bool,
    const COMMIT: bool,
>(
    mut output: response::raw::Output<'row, 'd, I, N, LIVE, true, TAGGED>,
    mut writer: streams::Writer<'_, 'd, Plan>,
    progress: Result<ControlFlow<crate::conn::DataBlock>, crate::conn::Error>,
    owner: C,
    end: ControlFlow<life::Outcome, T>,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: task::raw::Incoming<'d>,
    E: event::Evidence,
    M: life::Mode<C, stream::Key, Observer: Transitions>,
    P: task::raw::Diagnostics<C, M, E, TASK>,
    T: response::raw::End<'d, C>,
{
    let call = identify(owner, output.key());
    match progress {
        Ok(ControlFlow::Break(block)) => {
            return ControlTurn::blocked(block).apply(output.retain());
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
        Ok(ControlFlow::Continue(())) => {}
    }
    if !output.head().pending.is_empty() {
        if TASK {
            output.head().observe(mode, call);
        }
        return unsafe {
            send::<_, E, _, _, _, _, N, LIVE, false, TASK>(
                output.into_body(),
                writer,
                owner,
                end,
                mode,
                report,
                None,
            )
        };
    }
    match end {
        ControlFlow::Break(outcome) => {
            let settled = matches!(output.head().count, Count::Settled);
            let finished = writer.finish();
            if TASK {
                output.head().observe(mode, call);
            }
            if let Err(error) = finished {
                drop(output);
                let error = report.failure(mode, call, error);
                if TASK {
                    call.retire(mode, life::Outcome::Rejected);
                }
                drop(error);
                return ControlTurn::idle();
            }
            if TASK {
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
            match unsafe { task.resume(call.stream()) } {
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
    const LIVE: bool,
    const TAGGED: bool,
    const TASK: bool,
>(
    mut output: response::raw::Output<'row, 'd, I, N, LIVE, false, TAGGED>,
    mut writer: streams::Writer<'_, 'd, Plan>,
    owner: C,
    end: ControlFlow<life::Outcome, T>,
    mode: &mut M,
    report: &mut P,
    staged: Option<ControlFlow<DataBlock, crate::flow::Inline>>,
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
        ControlFlow::Continue(_) => Boundary::More,
    };
    let result = match staged {
        Some(grant) => Ok(grant.map_continue(|credit| {
            let boundary = if output.pending().is_empty() {
                boundary
            } else {
                Boundary::More
            };
            // SAFETY: the same exclusive writer and HEADERS journal issued this DATA grant.
            unsafe { streams::raw::staged(&mut writer, credit, boundary) }
        })),
        None => writer.send_pending::<TASK, _, _>(
            output.pending(),
            boundary,
            &mut owners::Sink::new(mode, owner),
        ),
    };
    match result {
        Ok(ControlFlow::Break(block)) => {
            ControlTurn::from_step(DataTurn::Blocked(block), WorkClass::Data).apply(output.retain())
        }
        Ok(ControlFlow::Continue(_)) if !output.pending().is_empty() => {
            ControlTurn::from_step(DataTurn::Progress(WorkClass::Data), WorkClass::Data)
                .apply(output.retain())
        }
        Ok(ControlFlow::Continue(_)) => match end {
            ControlFlow::Break(outcome) => {
                let finished = writer.finish();
                drop(output);
                match finished {
                    Ok(()) => {
                        if TASK {
                            call.retire(mode, outcome);
                        }
                        ControlTurn::from_step(DataTurn::Complete, WorkClass::Data)
                    }
                    Err(error) => {
                        let error = report.failure(mode, call, error);
                        if TASK {
                            call.retire(mode, life::Outcome::Rejected);
                        }
                        drop(error);
                        ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
                    }
                }
            }
            ControlFlow::Continue(task) => match unsafe { task.resume(call.stream()) } {
                Ok(()) => {
                    drop(output);
                    ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
                }
                Err((task, code)) => {
                    drop(output);
                    unsafe { task.cancel(call, mode) };
                    report.retired(mode, owner, writer.reset::<E>(code));
                    call.retire(mode, life::Outcome::Rejected);
                    ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
                }
            },
        },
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
    const LIVE: bool,
    const TAGGED: bool,
    const TASK: bool,
    const FRESH: bool,
>(
    mut output: response::raw::Output<'row, 'd, I, N, LIVE, true, TAGGED>,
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
    M: life::Mode<C, stream::Key, Observer: Transitions>,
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
    let (writer, progress) = if FRESH && !M::ENABLED {
        streams::raw::publish::<true, _>(prepared)
    } else {
        streams::raw::publish::<false, _>(prepared)
    };
    if let Ok(ControlFlow::Continue(Some(length))) = progress {
        if TASK {
            output.head().observe(mode, call);
        }
        // SAFETY: the same exclusive writer just published the corresponding tail header.
        return unsafe {
            send::<_, E, _, _, _, _, N, LIVE, false, TASK>(
                output.into_body(),
                writer,
                owner,
                end,
                mode,
                report,
                Some(length),
            )
        };
    }
    let progress = progress.map(|step| step.map_continue(|_body| ()).map_break(DataBlock::from));
    unsafe {
        head::<_, E, _, _, _, _, N, LIVE, TAGGED, TASK, true>(
            output, writer, progress, owner, end, mode, report,
        )
    }
}
