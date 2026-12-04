use crate::{
    Code, metadata,
    server::{
        Connection, Marked, call,
        config::Limits,
        output::{self, Phase},
        runtime::{run::Failure, state},
    },
};
use o3::{
    buffer,
    depot::{
        self,
        index::{self, set},
        queue::links,
    },
};
use sark_core::{
    life::{mode, owners},
    manifold::{schedule, server::drain, stream::Boundary},
};
use sark_h2::server::app;
use sark_h2::{
    conn::{self, event, machine::streams::Writer},
    frame::numbers::ErrorCode,
};
use sark_http::field::{self, Entry, Lower, metadata::section::rules::RawSelection};
use std::{
    ops::ControlFlow,
    ptr::{self, NonNull},
};

/// # Safety
/// Use this store's original bitmap, limits and event budget.
pub(in crate::server) unsafe fn produce<'d, Route, P: Iterator, T, E: event::Evidence>(
    store: &mut state::raw::Store<'d, Route, P, T>,
    readyset: &Marked,
    native: &mut Connection<'d, E, impl RawSelection>,
    limits: &Limits,
    events: &mut drain::Events<'_, 'd>,
) -> ControlFlow<()>
where
    for<'value> &'value P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
{
    let Some(_permit) = events.permit() else {
        return ControlFlow::Break(());
    };
    let Some(ready) = store.io.work.output(readyset) else {
        native.control().goaway(ErrorCode::InternalError);
        return ControlFlow::Break(());
    };
    let Some(mut entry) = store.rows.entry_at_mut(ready.index().raw()) else {
        native.control().goaway(ErrorCode::InternalError);
        return ControlFlow::Break(());
    };
    let io = &mut store.io;
    let call::raw::Stream {
        producer,
        item,
        pending,
        phase,
        ..
    } = unsafe { entry.get_mut().producer() };
    let phase = *phase;
    let code = 'terminal: {
        let encoded = 'encode: {
            let message = match &mut *item {
                Some(message) => {
                    break 'encode unsafe {
                        io.encode::<true, true, _>(pending, &*message, limits)
                    };
                }
                slot @ None => {
                    match io.can_pull(limits) {
                        Ok(true) => {}
                        Ok(false) => break 'encode Ok(false),
                        Err(code) => break 'terminal code,
                    }
                    match producer.next() {
                        Some(message) => slot.insert(message),
                        None => break 'terminal Code::Ok,
                    }
                }
            };
            unsafe { io.encode::<true, false, _>(pending, &*message, limits) }
        };
        match encoded {
            Ok(true) => {
                *item = None;
                ready.clear(set::Id::at::<1>());
                ready.clear(set::Id::at::<2>());
                if phase != Phase::Head {
                    entry.activate(schedule::Activation::Activate {
                        blocked: None,
                        class: schedule::WorkClass::Data,
                    });
                }
            }
            Ok(false) => {
                ready.clear(set::Id::at::<1>());
                ready.set(set::Id::at::<2>());
            }
            Err(code) => break 'terminal code,
        }
        return ControlFlow::Continue(());
    };
    let row = NonNull::from(entry.get_mut());
    unsafe {
        ptr::drop_in_place(row.as_ptr());
        call::raw::State::write_status(row, code, phase);
    }
    ready.clear(set::Id::at::<1>());
    ready.clear(set::Id::at::<2>());
    entry.activate(schedule::Activation::control(None));
    ControlFlow::Continue(())
}

/// # Safety
/// Use this store’s connection, bitmap and report owner after draining its flow wakes.
pub(in crate::server) unsafe fn egress<
    'd,
    Route,
    P: Iterator,
    T,
    E: event::Evidence,
    O: Copy,
    D: app::Diagnostic<Failure, O>,
>(
    store: &mut state::raw::Store<'d, Route, P, T>,
    readyset: &Marked,
    native: &mut Connection<'d, E, impl RawSelection>,
    owner: O,
    report: &mut D,
    released: bool,
) where
    for<'value> &'value P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
{
    if released {
        store.rows.wake_egress();
    }
    let state::raw::Store { rows, io } = store;
    let mut prepared = false;
    let mut released = false;
    let (rows, _) = {
        let mut round = rows.round::<false>();
        'round: while let Some((mut entry, advance)) = round.next() {
            let class = advance.class();
            let key = entry.key();
            let ready = unsafe {
                depot::raw::Project::project(
                    readyset,
                    index::Ordinal::new(links::Index::from(key).get()),
                )
            };
            let index = ready.index().raw();
            'terminal: {
                let (mut writer, error) = 'write: {
                    match class {
                        schedule::WorkClass::Control => {
                            let trailer;
                            let (fields, boundary): (&[Entry<'_>], _) =
                                match unsafe { entry.get_mut().output() } {
                                    call::raw::State::Unary { .. }
                                    | call::raw::State::Stream { .. } => {
                                        (&output::HEADERS, Boundary::More)
                                    }
                                    call::raw::State::Status { code, phase } => match *phase {
                                        Phase::Head => (&output::HEADERS, Boundary::More),
                                        Phase::Body => {
                                            trailer = [Entry::new(
                                                field::literal!(Lower::try_bytes(b"grpc-status")),
                                                code.as_field(),
                                            )];
                                            (&trailer, Boundary::End)
                                        }
                                        Phase::Partial(never) => match never {},
                                    },
                                    call::raw::State::Input { route, .. } => match *route {},
                                };
                            let (writer, result) =
                                match Writer::headers(native, key, fields, boundary, &mut prepared)
                                {
                                    Ok(admitted) => admitted,
                                    Err(conn::Error::HeaderBusy) => {
                                        advance.blocked(entry, conn::DataBlock::Egress, class);
                                        continue 'round;
                                    }
                                    Err(error) => {
                                        unsafe {
                                            io.clear_row(index, entry.get_mut(), &mut released)
                                        };
                                        native.streams().cancel(key, ErrorCode::InternalError);
                                        report.diagnostic(owner, app::Error::Connection(error));
                                        break 'terminal;
                                    }
                                };
                            match result {
                                Ok(ControlFlow::Break(block)) => {
                                    drop(writer);
                                    advance.blocked(entry, block, class);
                                    continue 'round;
                                }
                                Err(error) => break 'write (writer, error),
                                Ok(ControlFlow::Continue(())) => {}
                            }
                            if matches!(boundary, Boundary::End) {
                                if let Err(error) = writer.finish() {
                                    unsafe { io.clear_row(index, entry.get_mut(), &mut released) };
                                    report.diagnostic(owner, app::Error::Connection(error));
                                }
                                break 'terminal;
                            }
                            drop(writer);
                            match unsafe { entry.get_mut().output() } {
                                call::raw::State::Unary { phase, .. } => {
                                    *phase = Phase::Body;
                                    advance.progress(entry, schedule::WorkClass::Data, class);
                                }
                                call::raw::State::Stream { phase, pending, .. } => {
                                    *phase = Phase::Body;
                                    if pending.is_empty() {
                                        advance.idle(entry, class);
                                    } else {
                                        advance.progress(entry, schedule::WorkClass::Data, class);
                                    }
                                }
                                call::raw::State::Status { phase, .. } => {
                                    *phase = Phase::Body;
                                    advance.progress(entry, schedule::WorkClass::Control, class);
                                }
                                call::raw::State::Input { route, .. } => match *route {},
                            }
                            continue 'round;
                        }
                        schedule::WorkClass::Data => {
                            let mut writer = match Writer::new(native, key) {
                                Ok(writer) => writer,
                                Err(error) => {
                                    unsafe { io.clear_row(index, entry.get_mut(), &mut released) };
                                    native.streams().cancel(key, ErrorCode::InternalError);
                                    report.diagnostic(owner, app::Error::Connection(error));
                                    break 'terminal;
                                }
                            };
                            let (pending, phase) = match unsafe { entry.get_mut().data() } {
                                call::raw::State::Unary { pending, phase }
                                | call::raw::State::Stream { pending, phase, .. } => {
                                    (pending, phase)
                                }
                                call::raw::State::Input { route, .. } => match *route {},
                                call::raw::State::Status { code, .. } => match *code {},
                            };
                            let mut mode = mode::Disabled;
                            let mut sink = owners::Sink::new(&mut mode, ());
                            let amount = match writer.send_pending::<false, _, _>(
                                pending,
                                Boundary::More,
                                &mut sink,
                            ) {
                                Ok(ControlFlow::Continue(amount)) => amount,
                                Ok(ControlFlow::Break(block)) => {
                                    drop(writer);
                                    advance.blocked(entry, block, class);
                                    continue 'round;
                                }
                                Err(error) => break 'write (writer, error),
                            };
                            let complete = pending.is_empty();
                            unsafe { io.written(amount, complete, &mut released) };
                            *phase = if complete {
                                Phase::Body
                            } else {
                                Phase::Partial(())
                            };
                            drop(writer);
                            if !complete {
                                advance.progress(entry, schedule::WorkClass::Data, class);
                                continue 'round;
                            }
                            match unsafe { entry.get_mut().data() } {
                                call::raw::State::Unary { .. } => {
                                    let row = NonNull::from(entry.get_mut());
                                    unsafe {
                                        call::raw::State::write_status(row, Code::Ok, Phase::Body)
                                    };
                                    advance.progress(entry, schedule::WorkClass::Control, class);
                                }
                                call::raw::State::Stream { .. } => {
                                    ready.clear(set::Id::at::<2>());
                                    ready.set(set::Id::at::<1>());
                                    advance.idle(entry, class);
                                }
                                call::raw::State::Input { route, .. } => match *route {},
                                call::raw::State::Status { code, .. } => match *code {},
                            }
                            continue 'round;
                        }
                    }
                };
                if writer.clear().is_continue() {
                    prepared = true;
                }
                unsafe { io.clear_row(index, entry.get_mut(), &mut released) };
                let _ = writer.reset::<event::Ignore>(ErrorCode::InternalError);
                report.diagnostic(owner, app::Error::Connection(error));
            }
            io.cancel(key);
            ready.clear(set::Id::at::<0>());
            ready.clear(set::Id::at::<1>());
            ready.clear(set::Id::at::<2>());
            advance.complete(entry, class);
        }
        round.finish()
    };
    if prepared {
        rows.wake_egress();
    }
    if released {
        io.work.released(rows.capacity());
    }
}
