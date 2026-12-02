use crate::{
    Code,
    server::{
        call,
        config::{Call, Limits},
        output::{self, Phase},
        runtime::state::{Io, Store},
    },
};
use o3::depot::{
    index::{self, set},
    queue::links,
    raw::Project as _,
};
use sark_core::manifold::{schedule, server::Connection as _, stream::Boundary};
use sark_h2::{
    conn::{self, event, machine::streams::Writer},
    server::{
        app,
        runtime::{Drain, Read},
    },
    stream::Key,
};
use std::{ops::ControlFlow, ptr::NonNull};

impl<'d> Io<'d> {
    /// # Safety
    /// The row and index belong to this IO root, after any prepared header rollback.
    pub(in crate::server) unsafe fn clear_row<R, P: Iterator, T>(
        &mut self,
        index: usize,
        row: &mut call::State<'d, R, P, Code, T>,
        released: &mut bool,
    ) {
        match row {
            call::State::Input { input, .. } => unsafe {
                self.release(index, input);
                self.clear_messages(index);
            },
            call::State::Unary { pending, .. } | call::State::Stream { pending, .. } => unsafe {
                self.clear_output(pending, released);
            },
            call::State::Status { .. } => {}
        }
    }
}

impl<'d, R, P: Iterator, T> Store<'d, R, P, T>
where
    for<'value> &'value P::Item: o3::buffer::raw::Initializer,
    T: Default + From<crate::metadata::Decoded>,
{
    pub(in crate::server) fn produce(
        io: &mut Io<'d>,
        mut entry: schedule::Occupied<'_, Key, call::State<'d, R, P, Code, T>, conn::DataBlock>,
        ready: set::Entry<&set::State<Call, usize, 3>, Call, usize, 3>,
        limits: &Limits,
    ) {
        let call::raw::StreamVariant {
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
                // The same exclusive IO owner still holds the successful count admission.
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
            return;
        };
        // Pending is Empty: end/error did not publish or charge a new message.
        // Producer and the original optional item are destroyed exactly once in place.
        let row = NonNull::from(entry.get_mut());
        unsafe {
            std::ptr::drop_in_place(row.as_ptr());
            call::raw::write_status(row, code, phase);
        }
        ready.clear(set::Id::at::<1>());
        ready.clear(set::Id::at::<2>());
        entry.activate(schedule::Activation::control(None));
    }

    pub(in crate::server) fn egress<'a, 'work, A, G, E, O, D, H>(
        &mut self,
        readiness: &set::State<Call, usize, 3>,
        read: &mut Read<'a, 'work, 'd, A, E, O, H, D, G>,
        released: bool,
    ) -> bool
    where
        E: event::Evidence,
        O: Copy,
        A: app::Spec<'d, G>,
        D: app::Diagnostic<A::Failure, O>,
        Read<'a, 'work, 'd, A, E, O, H, D, G>: Drain<'d, App = A, Router = G, Evidence = E>,
    {
        while let Some(wake) = read.poll_wake() {
            self.rows.wake(wake);
        }
        let owner = read.turn.owner();
        let native = &mut *read.connection;
        let report = &mut *read.report;
        if released {
            self.rows.wake_egress();
        }
        let Store { rows, io } = self;
        let mut prepared = false;
        let mut output_released = false;
        let (rows, _) = {
            let mut round = rows.round::<false>();
            'round: while let Some((mut entry, advance)) = round.next() {
                let class = advance.class();
                let key = entry.key();
                let ready = unsafe {
                    readiness.project(index::Ordinal::new(links::Index::from(key).get()))
                };
                let index = ready.index().raw();
                'terminal: {
                    let (mut writer, error) = 'write: {
                        match class {
                            schedule::WorkClass::Control => {
                                let trailer;
                                let (fields, boundary): (&[sark_http::field::Entry<'static>], _) =
                                    match unsafe { entry.get_mut().output() } {
                                        // This native Control selection owns initial message headers.
                                        call::State::Unary { .. } | call::State::Stream { .. } => {
                                            (&output::HEADERS, Boundary::More)
                                        }
                                        call::State::Status { code, phase } => match *phase {
                                            Phase::Head => (&output::HEADERS, Boundary::More),
                                            Phase::Body => {
                                                trailer = [sark_http::field::Entry::new(
                                                    sark_http::field::literal!(
                                                        sark_http::field::Lower::try_bytes(
                                                            b"grpc-status"
                                                        )
                                                    ),
                                                    code.as_field(),
                                                )];
                                                (&trailer, Boundary::End)
                                            }
                                            Phase::Partial(never) => match never {},
                                        },
                                        call::State::Input { route, .. } => match *route {},
                                    };
                                let (writer, result) = match Writer::headers(
                                    native,
                                    key,
                                    fields,
                                    boundary,
                                    &mut prepared,
                                ) {
                                    Ok(admitted) => admitted,
                                    Err(conn::Error::HeaderBusy) => {
                                        advance.blocked(entry, conn::DataBlock::Egress, class);
                                        continue 'round;
                                    }
                                    Err(error) => {
                                        // No admitted Writer exists. Matching Prepared was rolled back
                                        // by the original constructor before this outer error.
                                        unsafe {
                                            io.clear_row(
                                                index,
                                                entry.get_mut(),
                                                &mut output_released,
                                            )
                                        };
                                        native.reset(
                                            key,
                                            sark_core::manifold::client::event::Reset::Internal,
                                        );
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
                                        // Terminal lookup failed after the headers were committed.
                                        // The consumed Writer already retired its exact native row;
                                        // committed egress remains owned through native completion.
                                        unsafe {
                                            io.clear_row(
                                                index,
                                                entry.get_mut(),
                                                &mut output_released,
                                            )
                                        };
                                        report.diagnostic(owner, app::Error::Connection(error));
                                    }
                                    break 'terminal;
                                }
                                drop(writer);
                                match unsafe { entry.get_mut().output() } {
                                    call::State::Unary { phase, .. } => {
                                        *phase = Phase::Body;
                                        advance.progress(entry, schedule::WorkClass::Data, class);
                                    }
                                    call::State::Stream { phase, pending, .. } => {
                                        *phase = Phase::Body;
                                        if pending.is_empty() {
                                            advance.idle(entry, class);
                                        } else {
                                            advance.progress(
                                                entry,
                                                schedule::WorkClass::Data,
                                                class,
                                            );
                                        }
                                    }
                                    call::State::Status { phase, .. } => {
                                        *phase = Phase::Body;
                                        advance.progress(
                                            entry,
                                            schedule::WorkClass::Control,
                                            class,
                                        );
                                    }
                                    call::State::Input { route, .. } => match *route {},
                                }
                                continue 'round;
                            }
                            schedule::WorkClass::Data => {
                                let mut writer = match Writer::new(native, key) {
                                    Ok(writer) => writer,
                                    Err(error) => {
                                        unsafe {
                                            io.clear_row(
                                                index,
                                                entry.get_mut(),
                                                &mut output_released,
                                            )
                                        };
                                        native.reset(
                                            key,
                                            sark_core::manifold::client::event::Reset::Internal,
                                        );
                                        report.diagnostic(owner, app::Error::Connection(error));
                                        break 'terminal;
                                    }
                                };
                                let (pending, phase) = match unsafe { entry.get_mut().data() } {
                                    call::State::Unary { pending, phase }
                                    | call::State::Stream { pending, phase, .. } => {
                                        (pending, phase)
                                    }
                                    call::State::Input { route, .. } => match *route {},
                                    call::State::Status { code, .. } => match *code {},
                                };
                                let mut mode = sark_core::life::mode::Disabled;
                                let mut sink = sark_core::life::owners::Sink::new(&mut mode, ());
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
                                // Only an encoded >=5-byte message or its strict suffix is on DATA.
                                let complete = pending.is_empty();
                                unsafe { io.written(amount, complete, &mut output_released) };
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
                                    call::State::Unary { .. } => {
                                        // Empty Pending has no remaining owner or credit.
                                        let row = NonNull::from(entry.get_mut());
                                        unsafe {
                                            call::raw::write_status(row, Code::Ok, Phase::Body)
                                        };
                                        advance.progress(
                                            entry,
                                            schedule::WorkClass::Control,
                                            class,
                                        );
                                    }
                                    call::State::Stream { .. } => {
                                        ready.clear(set::Id::at::<2>());
                                        ready.set(set::Id::at::<1>());
                                        advance.idle(entry, class);
                                    }
                                    call::State::Input { route, .. } => match *route {},
                                    call::State::Status { code, .. } => match *code {},
                                }
                                continue 'round;
                            }
                        }
                    };
                    // The original admitted Writer survives through app cleanup.
                    if writer.discard_pending() {
                        prepared = true;
                    }
                    unsafe { io.clear_row(index, entry.get_mut(), &mut output_released) };
                    let _ = writer.reset::<conn::event::Ignore>(
                        sark_h2::frame::numbers::ErrorCode::InternalError,
                    );
                    report.diagnostic(owner, app::Error::Connection(error));
                }
                io.cancel_deadline(key);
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
        if output_released {
            io.work.released(rows.capacity());
        }
        io.work.blocked(readiness).is_some()
    }
}
