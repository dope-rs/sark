use crate::Key;
use crate::{
    Code,
    protocol::response,
    server::{
        BLOCKED, Connection, Lease, Marked, OUTPUT, Ready, SEMANTIC, call,
        config::Limits,
        input,
        output::{Headers, Phase},
        runtime::state,
    },
};
use dope::core::driver::schedule::clock;
use o3::depot::index::set;
use sark_core::{
    deadline::Book as _,
    life::{
        exchange, mode, owners,
        session::report::{Report, Scope},
    },
    manifold::{schedule, server::drain, stream::Boundary},
};
use sark_h2::{
    conn::{self, event, machine::streams::Writer},
    frame::numbers::ErrorCode,
};
use sark_http::{
    field::{self, metadata::section::rules::RawSelection},
    literal,
    payload::response::status,
};
use std::{iter, ops::ControlFlow};

enum Next<'a> {
    End,
    Control(&'a mut Headers),
    Body(&'a mut Phase, bool),
}

pub(super) struct Store<'a, 'bank, 'd, G: call::Application<'d>> {
    pub(super) rows: &'a mut state::Rows<'bank, 'd, G>,
    pub(super) deadlines: &'a mut state::Deadlines<'d>,
    pub(super) io: &'a mut state::Io<'d>,
    pub(super) readyset: &'a Marked,
    pub(super) limits: &'a Limits,
}

impl<'a, 'bank, 'd, G: call::Application<'d>> Store<'a, 'bank, 'd, G> {
    pub(super) fn new(
        seats: &'a mut state::Seats<'bank, 'd, G>,
        io: &'a mut state::Io<'d>,
        lease: &Lease<'a, G>,
    ) -> Self {
        let (readyset, limits) = lease.parts();
        let (rows, timers) = seats.split();
        Self {
            rows,
            deadlines: timers,
            io,
            readyset,
            limits,
        }
    }

    pub(super) fn has_work(&self) -> bool {
        !self.readyset.is_empty(OUTPUT)
            || self.io.work.blocked(self.readyset).is_some()
            || self.rows.has_runnable()
    }

    pub(super) fn call(&mut self, key: Key) -> Option<state::Row<'_, 'bank, 'd, G>> {
        let (row, position) = self.rows.paired_entry(key)?;
        Some(state::Row {
            position,
            io: self.io,
            deadlines: self.deadlines,
            row,
            limits: self.limits,
        })
    }

    pub(super) fn close<E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
    ) {
        let mut indices = 0..self.rows.capacity();
        while !self.rows.is_empty()
            && let Some((mut entry, mut position)) = self.rows.paired_scan(&mut indices)
        {
            let key = entry.key();
            self.deadlines.cancel(key);
            let _ = native.egress().discard(key);
            let _ = state::Row::<G>::clear_row::<true>(
                self.io,
                &mut position,
                entry.get_mut(),
                &mut false,
            );
            entry.discard();
        }
        self.io.egress_released = false;
    }

    pub(super) fn expire<E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
        now: clock::Moment<'d>,
        events: &mut drain::Events<'_, 'd>,
    ) -> ControlFlow<()> {
        let now = now.into();
        while let Some(due) = self.deadlines.due(now) {
            let Some(_permit) = events.permit() else {
                return ControlFlow::Break(());
            };
            let key = due.remove().key;
            if let Some(call) = self.call(key) {
                call.fail::<true, _>(native, Code::DeadlineExceeded);
            }
        }
        ControlFlow::Continue(())
    }

    pub(super) fn semantic<E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
        events: &mut drain::Events<'_, 'd>,
    ) -> ControlFlow<()> {
        let Some(_permit) = events.permit() else {
            return ControlFlow::Break(());
        };
        let Some(selected) = set::Entry::take_front(self.readyset, SEMANTIC) else {
            native.goaway(ErrorCode::InternalError);
            return ControlFlow::Break(());
        };
        let ready = selected.into_entry();
        let Some((row, position)) = self.rows.paired_scan(iter::once(ready.index().raw())) else {
            native.goaway(ErrorCode::InternalError);
            return ControlFlow::Break(());
        };
        let mut call = state::Row {
            io: self.io,
            deadlines: self.deadlines,
            row,
            position,
            limits: self.limits,
        };
        match call.step() {
            Ok(input::Turn::Idle) => {}
            Ok(input::Turn::Pending) => ready.set(SEMANTIC),
            Ok(input::Turn::Complete) => call.row.activate(schedule::Activation::control(None)),
            Err(code) => call.fail::<false, _>(native, code),
        }
        ControlFlow::Continue(())
    }

    pub(super) fn produce<E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
        events: &mut drain::Events<'_, 'd>,
        retry: Option<Ready<'a>>,
    ) -> ControlFlow<()> {
        let Some(_permit) = events.permit() else {
            return ControlFlow::Break(());
        };
        let Some(ready) = self.io.work.output(self.readyset, retry) else {
            native.goaway(ErrorCode::InternalError);
            return ControlFlow::Break(());
        };
        let Some(mut entry) = self.rows.scan(iter::once(ready.index().raw())) else {
            native.goaway(ErrorCode::InternalError);
            return ControlFlow::Break(());
        };
        let io = &mut *self.io;
        let limits = self.limits;
        let call::State::Stream {
            producer,
            item,
            pending,
            phase,
        } = entry.get_mut()
        else {
            unreachable!("producer")
        };
        let headed = *phase != Phase::Head;
        let code = 'terminal: {
            let encoded = 'encode: {
                let message = match &mut *item {
                    Some(message) => {
                        break 'encode io.encode::<true, true, _>(pending, message, limits);
                    }
                    slot @ None => {
                        if !io.can_pull(limits) {
                            break 'encode Ok(false);
                        }
                        match producer.next() {
                            Some(message) => slot.insert(message),
                            None => break 'terminal Code::Ok,
                        }
                    }
                };
                io.encode::<true, false, _>(pending, message, limits)
            };
            match encoded {
                Ok(true) => {
                    *item = None;
                    if headed {
                        entry.activate(schedule::Activation::data(None));
                    }
                }
                Ok(false) => ready.set(BLOCKED),
                Err(code) => break 'terminal code,
            }
            return ControlFlow::Continue(());
        };
        let phase = if headed {
            Headers::Trailers
        } else {
            Headers::Initial
        };
        *entry.get_mut() = call::State::Status { code, phase };
        entry.activate(schedule::Activation::control(None));
        ControlFlow::Continue(())
    }

    pub(super) fn egress<E: event::Evidence, O: Copy, D: Report<O, Key, conn::Error>>(
        &mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
        owner: O,
        report: &mut D,
        wake: bool,
    ) -> ControlFlow<()> {
        if wake {
            self.rows.wake_egress();
        }
        let Self { rows, io, .. } = self;
        let mut prepared = false;
        let mut released = false;
        let (rows, _) = {
            let mut round = rows.round::<false>();
            'round: while let Some((mut entry, advance, mut position)) = round.next_paired() {
                let class = advance.class();
                let key = entry.key();
                let call = exchange::Id::new(owner, key);
                'terminal: {
                    let (mut writer, error) = 'write: {
                        match class {
                            schedule::WorkClass::Control => {
                                let output = entry.get_mut();
                                let out = native.egress();
                                let held = &mut prepared;
                                let first = response::Initial(());
                                let (send, next) = match output {
                                    call::State::Status { code, phase } => match *phase {
                                        Headers::Rejected => (
                                            Writer::headers(
                                                out,
                                                key,
                                                (first, *code),
                                                Boundary::End,
                                                held,
                                            ),
                                            Next::End,
                                        ),
                                        Headers::Unsupported => {
                                            let http = literal!(status::Code::from_u16(415));
                                            let fields = field::Response::new(http, ());
                                            (
                                                Writer::headers(
                                                    out,
                                                    key,
                                                    fields,
                                                    Boundary::End,
                                                    held,
                                                ),
                                                Next::End,
                                            )
                                        }
                                        Headers::Trailers => (
                                            Writer::headers(out, key, *code, Boundary::End, held),
                                            Next::End,
                                        ),
                                        Headers::Initial => (
                                            Writer::headers(out, key, first, Boundary::More, held),
                                            Next::Control(phase),
                                        ),
                                    },
                                    call::State::Unary { phase, .. } => (
                                        Writer::headers(out, key, first, Boundary::More, held),
                                        Next::Body(phase, true),
                                    ),
                                    call::State::Stream { phase, pending, .. } => (
                                        Writer::headers(out, key, first, Boundary::More, held),
                                        Next::Body(phase, !pending.is_empty()),
                                    ),
                                    call::State::Input { .. } => unreachable!("control"),
                                };
                                let (writer, result) = match send {
                                    Ok(admitted) => admitted,
                                    Err(conn::Error::HeaderBusy) => {
                                        advance.blocked(entry, conn::DataBlock::Egress, class);
                                        continue 'round;
                                    }
                                    Err(error) => {
                                        let _ = state::Row::<G>::clear_row::<false>(
                                            io,
                                            &mut position,
                                            entry.get_mut(),
                                            &mut released,
                                        );
                                        native.egress().cancel(key, ErrorCode::InternalError);
                                        report.protocol(Scope::Exchange(call), &error);
                                        break 'terminal;
                                    }
                                };
                                match result {
                                    Ok(ControlFlow::Break(block)) => {
                                        advance.blocked(entry, block, class);
                                        continue 'round;
                                    }
                                    Err(error) => break 'write (writer, error),
                                    Ok(ControlFlow::Continue(())) => {}
                                }
                                match next {
                                    Next::End => {
                                        writer.finish();
                                        break 'terminal;
                                    }
                                    Next::Control(phase) => {
                                        *phase = Headers::Trailers;
                                        advance.progress(entry, class, class);
                                    }
                                    Next::Body(phase, data) => {
                                        *phase = Phase::Body;
                                        if data {
                                            advance.progress(
                                                entry,
                                                schedule::WorkClass::Data,
                                                class,
                                            );
                                        } else {
                                            advance.idle(entry, class);
                                        }
                                    }
                                }
                                continue 'round;
                            }
                            schedule::WorkClass::Data => {
                                let mut writer = match Writer::new(native.egress(), key) {
                                    Ok(writer) => writer,
                                    Err(error) => {
                                        let _ = state::Row::<G>::clear_row::<false>(
                                            io,
                                            &mut position,
                                            entry.get_mut(),
                                            &mut released,
                                        );
                                        native.egress().cancel(key, ErrorCode::InternalError);
                                        report.protocol(Scope::Exchange(call), &error);
                                        break 'terminal;
                                    }
                                };
                                let (pending, phase, stream) = match entry.get_mut() {
                                    call::State::Unary { pending, phase } => {
                                        (pending, phase, false)
                                    }
                                    call::State::Stream { pending, phase, .. } => {
                                        (pending, phase, true)
                                    }
                                    call::State::Input { .. } | call::State::Status { .. } => {
                                        unreachable!("data")
                                    }
                                };
                                let mut mode = mode::Disabled(());
                                let mut sink = owners::Sink::new(&mut mode, ());
                                let sent = match writer.send_pending::<false, _, _>(
                                    pending,
                                    Boundary::More,
                                    &mut sink,
                                ) {
                                    Ok(sent) => sent,
                                    Err(error) => break 'write (writer, error),
                                };
                                let complete = pending.is_empty();
                                if sent.bytes != 0 || complete {
                                    io.written(sent.bytes, complete, &mut released);
                                    *phase = if complete {
                                        Phase::Body
                                    } else {
                                        Phase::Partial
                                    };
                                }
                                if let Some(block) = sent.blocked {
                                    advance.blocked(entry, block, class);
                                    continue 'round;
                                }
                                if !complete {
                                    advance.progress(entry, schedule::WorkClass::Data, class);
                                    continue 'round;
                                }
                                if stream {
                                    position.ready().set(OUTPUT);
                                    advance.idle(entry, class);
                                } else {
                                    *entry.get_mut() = call::State::Status {
                                        code: Code::Ok,
                                        phase: Headers::Trailers,
                                    };
                                    advance.progress(entry, schedule::WorkClass::Control, class);
                                }
                                continue 'round;
                            }
                        }
                    };
                    if writer.clear().is_continue() {
                        prepared = true;
                    }
                    let _ = state::Row::<G>::clear_row::<false>(
                        io,
                        &mut position,
                        entry.get_mut(),
                        &mut released,
                    );
                    let _ = writer.reset::<event::Ignore>(ErrorCode::InternalError);
                    report.protocol(Scope::Exchange(call), &error);
                }
                self.deadlines.cancel(key);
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
        if wake || released && !self.readyset.is_empty(BLOCKED) {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    }
}
