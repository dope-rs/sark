use crate::{
    Code, encode,
    protocol::response,
    server::{
        BLOCKED, Connection, Lease, Marked, OUTPUT, Ready, SEMANTIC, call,
        config::Limits,
        input,
        output::Phase,
        runtime::state::{self, lanes},
    },
};
use dope::core::driver::schedule::clock;
use o3::{
    base::cell::region,
    buffer::segments,
    depot::{capacity::Count, index::set},
    mem::slot,
};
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
    server::app,
    stream::Key,
};
use sark_http::field::metadata::section::rules::RawSelection;
use std::{
    ops::ControlFlow,
    ptr::{self, NonNull},
};

type Row<'d, G> = call::raw::State<
    'd,
    G,
    <G as call::raw::Application<'d>>::Producer,
    Code,
    <G as call::raw::Application<'d>>::Trailers,
>;

pub(in crate::server) struct Store<'bank, 'd, G: call::raw::Application<'d>> {
    pub(super) rows: schedule::Runtime<Key, Row<'d, G>, conn::DataBlock>,
    pub(super) io: state::raw::Io<'d>,
    pub(super) readyset: &'bank Marked,
    pub(super) limits: &'bank Limits,
}

impl<'bank, 'd, G: call::raw::Application<'d>> Store<'bank, 'd, G> {
    pub(super) fn try_new(
        lease: &Lease<'bank, G>,
        capacity: app::Capacity,
    ) -> Result<Self, state::Error> {
        let (readyset, limits) = lease.parts();
        let plan = capacity.streams();
        let calls = plan.capacity();
        let input = limits.input();
        Ok(Self {
            rows: schedule::Runtime::try_bounded(plan, calls).map_err(state::Error::Storage)?,
            io: state::raw::Io {
                input: input::Store::try_new(calls, Count::new(capacity.data()), input.count())
                    .map_err(state::Error::Storage)?,
                segments: segments::raw::Inbox::try_new(segments::Plan {
                    segments: input.segments(),
                    chains: input.segments() / 2,
                })
                .map_err(state::Error::Storage)?,
                output_messages: 0,
                output_bytes: 0,
                work: lanes::Schedule::default(),
                egress_released: false,
                capacity: calls,
                call_deadlines: None,
            },
            readyset,
            limits,
        })
    }

    pub(super) fn deadline(&self) -> Option<clock::Deadline<'d>> {
        Some(self.io.call_deadlines.as_ref()?.peek()?.1.at)
    }

    pub(super) fn has_work(&self, now: clock::Moment<'d>) -> bool {
        matches!(self.deadline(), Some(at) if at <= now)
            || !self.readyset.get::<OUTPUT>().is_empty()
            || self.io.work.blocked(self.readyset).is_some()
            || self.rows.has_runnable()
    }

    pub(super) fn is_quiescent(&self) -> bool {
        self.rows.is_empty()
            && self.io.input.is_empty()
            && self.io.output_messages == 0
            && self.io.output_bytes == 0
            && self.readyset.get::<SEMANTIC>().is_empty()
            && self.readyset.get::<OUTPUT>().is_empty()
            && self.readyset.get::<BLOCKED>().is_empty()
            && self.deadline().is_none()
    }

    pub(super) fn call(&mut self, key: Key) -> Option<state::raw::Row<'_, 'd, G>> {
        let row = self.rows.entry(key)?;
        Some(state::raw::Row {
            ready: state::raw::Row::<G>::ready(self.readyset, key),
            io: &mut self.io,
            row,
            limits: self.limits,
        })
    }

    pub(super) fn close<E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
    ) {
        for index in 0..self.rows.capacity() {
            let Some(mut entry) = self.rows.entry_at_mut(index) else {
                continue;
            };
            let key = entry.key();
            let _ = native.egress().discard(key);
            let ready = state::raw::Row::<G>::ready(self.readyset, key);
            state::raw::Row::<G>::clear_row(&mut self.io, &ready, entry.get_mut(), &mut false);
            entry.discard();
        }
        self.io.call_deadlines = None;
        self.io.egress_released = false;
        if !self.is_quiescent() {
            native.goaway(ErrorCode::InternalError);
        }
    }

    pub(super) fn expire<E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
        now: clock::Moment<'d>,
        events: &mut drain::Events<'_, 'd>,
    ) -> ControlFlow<()> {
        let now = now.into();
        while let Some(due) = self
            .io
            .call_deadlines
            .as_mut()
            .and_then(|book| book.due(now))
        {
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
        let Some(selected) = set::Entry::take_front(self.readyset, set::Id::at::<SEMANTIC>())
        else {
            native.goaway(ErrorCode::InternalError);
            return ControlFlow::Break(());
        };
        let ready = selected.into_entry();
        let Some(row) = self.rows.entry_at_mut(ready.index().raw()) else {
            native.goaway(ErrorCode::InternalError);
            return ControlFlow::Break(());
        };
        let mut call = state::raw::Row {
            io: &mut self.io,
            row,
            ready,
            limits: self.limits,
        };
        match call.step() {
            Ok(input::Turn::Idle) => {}
            Ok(input::Turn::Pending) => call.ready.set(set::Id::at::<SEMANTIC>()),
            Ok(input::Turn::Complete) => {
                region::Token::scope(|token| {
                    let slot = token.bind(unsafe {
                        slot::raw::Adopt::vacant(ptr::from_mut(call.row.get_mut()))
                    });
                    let ready = token.bind(call.ready);
                    let io = token.bind(&mut *call.io);
                    unsafe { G::respond_call(call::raw::Reply(slot), ready, io, call.limits) };
                });
                call.row.activate(schedule::Activation::control(None));
            }
            Err(code) => call.fail::<false, _>(native, code),
        }
        ControlFlow::Continue(())
    }

    /// # Safety
    /// Use this store's original bitmap, selected retry row, limits and event budget.
    pub(super) unsafe fn produce<E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
        events: &mut drain::Events<'_, 'd>,
        retry: Option<Ready<'bank>>,
    ) -> ControlFlow<()>
    where
        for<'value> &'value <G::Producer as Iterator>::Item: encode::raw::Payload,
    {
        let Some(_permit) = events.permit() else {
            return ControlFlow::Break(());
        };
        let Some(ready) = self.io.work.output(self.readyset, retry) else {
            native.goaway(ErrorCode::InternalError);
            return ControlFlow::Break(());
        };
        let Some(mut entry) = self.rows.entry_at_mut(ready.index().raw()) else {
            native.goaway(ErrorCode::InternalError);
            return ControlFlow::Break(());
        };
        let io = &mut self.io;
        let limits = self.limits;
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
                    ready.clear(set::Id::at::<OUTPUT>());
                    ready.clear(set::Id::at::<BLOCKED>());
                    if phase != Phase::Head {
                        entry.activate(schedule::Activation::data(None));
                    }
                }
                Ok(false) => {
                    ready.clear(set::Id::at::<OUTPUT>());
                    ready.set(set::Id::at::<BLOCKED>());
                }
                Err(code) => break 'terminal code,
            }
            return ControlFlow::Continue(());
        };
        *entry.get_mut() = call::raw::State::Status { code, phase };
        ready.clear(set::Id::at::<OUTPUT>());
        ready.clear(set::Id::at::<BLOCKED>());
        entry.activate(schedule::Activation::control(None));
        ControlFlow::Continue(())
    }

    pub(super) fn egress<E: event::Evidence, O: Copy, D: Report<O, Key, conn::Error>>(
        &mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
        owner: O,
        report: &mut D,
        released: bool,
    ) {
        if released {
            self.rows.wake_egress();
        }
        let Self {
            rows, io, readyset, ..
        } = self;
        let mut prepared = false;
        let mut released = false;
        let (rows, _) = {
            let mut round = rows.round::<false>();
            'round: while let Some((mut entry, advance)) = round.next_entry() {
                let class = advance.class();
                let key = entry.key();
                let call = exchange::Id::new(owner, key);
                let ready = state::raw::Row::<G>::ready(readyset, key);
                'terminal: {
                    let (mut writer, error) = 'write: {
                        match class {
                            schedule::WorkClass::Control => {
                                let output = unsafe { entry.get_mut().output() };
                                let trailer = match &*output {
                                    call::raw::State::Status {
                                        code,
                                        phase: Phase::Body,
                                    } => Some(*code),
                                    _ => None,
                                };
                                let send = match trailer {
                                    Some(code) => Writer::headers(
                                        native.egress(),
                                        key,
                                        code,
                                        Boundary::End,
                                        &mut prepared,
                                    ),
                                    None => Writer::headers(
                                        native.egress(),
                                        key,
                                        response::Initial(()),
                                        Boundary::More,
                                        &mut prepared,
                                    ),
                                };
                                let (writer, result) = match send {
                                    Ok(admitted) => admitted,
                                    Err(conn::Error::HeaderBusy) => {
                                        advance.blocked(entry, conn::DataBlock::Egress, class);
                                        continue 'round;
                                    }
                                    Err(error) => {
                                        state::raw::Row::<G>::clear_row(
                                            io,
                                            &ready,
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
                                if trailer.is_some() {
                                    writer.finish();
                                    break 'terminal;
                                }
                                match output {
                                    call::raw::State::Unary { phase, .. } => {
                                        *phase = Phase::Body;
                                        advance.progress(entry, schedule::WorkClass::Data, class);
                                    }
                                    call::raw::State::Stream { phase, pending, .. } => {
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
                                    call::raw::State::Status { phase, .. } => {
                                        *phase = Phase::Body;
                                        advance.progress(
                                            entry,
                                            schedule::WorkClass::Control,
                                            class,
                                        );
                                    }
                                    call::raw::State::Input { route, .. } => match *route {},
                                }
                                continue 'round;
                            }
                            schedule::WorkClass::Data => {
                                let mut writer = match Writer::new(native.egress(), key) {
                                    Ok(writer) => writer,
                                    Err(error) => {
                                        state::raw::Row::<G>::clear_row(
                                            io,
                                            &ready,
                                            entry.get_mut(),
                                            &mut released,
                                        );
                                        native.egress().cancel(key, ErrorCode::InternalError);
                                        report.protocol(Scope::Exchange(call), &error);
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
                                        Phase::Partial(())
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
                                match unsafe { entry.get_mut().data() } {
                                    call::raw::State::Unary { .. } => {
                                        let row = NonNull::from(entry.get_mut());
                                        unsafe {
                                            call::raw::State::write_status(
                                                row,
                                                Code::Ok,
                                                Phase::Body,
                                            )
                                        };
                                        advance.progress(
                                            entry,
                                            schedule::WorkClass::Control,
                                            class,
                                        );
                                    }
                                    call::raw::State::Stream { .. } => {
                                        ready.clear(set::Id::at::<BLOCKED>());
                                        ready.set(set::Id::at::<OUTPUT>());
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
                    state::raw::Row::<G>::clear_row(io, &ready, entry.get_mut(), &mut released);
                    let _ = writer.reset::<event::Ignore>(ErrorCode::InternalError);
                    report.protocol(Scope::Exchange(call), &error);
                }
                io.cancel(key);
                ready.clear(set::Id::at::<SEMANTIC>());
                ready.clear(set::Id::at::<OUTPUT>());
                ready.clear(set::Id::at::<BLOCKED>());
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
}
