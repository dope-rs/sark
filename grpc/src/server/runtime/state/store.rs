use crate::{
    Code, metadata,
    protocol::{request, section},
    server::{
        Bank, call,
        config::{Call, Limits},
        input,
        output::{self, Phase},
        runtime::{
            run::Failure,
            state::{self, Error, lanes},
        },
    },
};
use dope::core::driver::schedule::clock;
use o3::{
    base::{cell::region, time::Positive},
    buffer::{self, resident, segments, storage::Shared},
    depot::{
        self,
        capacity::Count,
        index::{self, set},
        queue::links,
    },
    mem::slot,
};
use sark_core::{
    deadline::Book as _,
    life::{mode, owners},
    manifold::{self, client::event::Reset, schedule, server::Connection as _, stream::Boundary},
};
use sark_h2::{
    ServerRole,
    conn::{
        self, event,
        machine::{self, streams::Writer},
    },
    frame::numbers::ErrorCode,
    server::{
        app,
        app::{Capacity, Spec},
        runtime::{Drain, Read},
    },
    stream::Key,
};
use sark_http::field::{self, Entry, Lower, metadata::section::rules};
use std::{
    mem::MaybeUninit,
    ops::ControlFlow,
    ptr::{self, NonNull},
};

pub struct Store<'d, R, P: Iterator, T = ()> {
    pub(in crate::server) rows:
        schedule::Runtime<Key, call::raw::State<'d, R, P, Code, T>, conn::DataBlock>,
    pub(in crate::server) io: state::raw::Io<'d>,
}

impl<'d, R, P: Iterator, T> Store<'d, R, P, T> {
    pub(in crate::server) fn try_new(limits: &Limits, cap: Capacity) -> Result<Self, Error> {
        let input = limits.input();
        Ok(Self {
            rows: schedule::Runtime::try_bounded(cap.streams(), cap.streams())
                .map_err(Error::Storage)?,
            io: state::raw::Io {
                input: input::Store::try_new(cap.streams(), Count::new(cap.data()), input.count())
                    .map_err(Error::Storage)?,
                segments: segments::raw::Header::try_new(segments::Plan {
                    segments: input.segments(),
                    chains: input.segments() / 2,
                })
                .map_err(Error::Storage)?,
                output_messages: 0,
                output_bytes: 0,
                work: lanes::Schedule::default(),
                egress_released: false,
                deadline_capacity: cap.streams(),
                call_deadlines: None,
            },
        })
    }
}

impl<'d, Route, P: Iterator, T> Store<'d, Route, P, T>
where
    for<'value> &'value P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
{
    pub(in crate::server) fn deadline(&self) -> Option<clock::Deadline<'d>> {
        self.io
            .call_deadlines
            .as_ref()?
            .peek()
            .map(|(_, item)| item.at)
    }

    pub(in crate::server) fn is_quiescent(&self, readyset: &set::State<Call, usize, 3>) -> bool {
        self.rows.is_empty()
            && self.io.input.is_empty()
            && self.io.output_messages == 0
            && self.io.output_bytes == 0
            && readyset.get::<0>().is_empty()
            && readyset.get::<1>().is_empty()
            && readyset.get::<2>().is_empty()
            && self.deadline().is_none()
    }

    pub(in crate::server) fn initial<'bank, G, E, O, D>(
        &mut self,
        readyset: &set::State<Call, usize, 3>,
        native: &mut machine::Connection<
            'd, ServerRole, <&'bank Bank as Spec<'d, G>>::Fields,
            Shared<resident::State<'d>>, rules::RejectPush, E,
        >,
        limits: &Limits,
        now: clock::Moment<'d>,
        key: Key,
        boundary: Boundary,
        raw: section::Owner,
        owner: O,
        report: &mut D,
    ) -> Result<(), Failure>
    where
        O: Copy,
        E: event::Evidence,
        G: call::raw::Application<'d, Call = call::raw::State<'d, Route, P, Code, T>>,
        D: app::Diagnostic<Failure, O>,
    {
        let ready = match readyset.try_entry(index::Ordinal::new(manifold::raw::Key::slot(key))) {
            Ok(ready) => ready,
            Err(cause) => return Err(Failure::Readiness { key, cause }),
        };
        let head = request::Head::from_owner(raw);
        let active = self.rows.len();
        let limit = self.rows.capacity();
        let full = active >= limit;
        let selected = match self.rows.select(key) {
            Ok(selected) => selected,
            Err(schedule::Insert::Occupied { .. }) => {
                native.reset(key, Reset::Internal);
                return Ok(());
            }
            Err(schedule::Insert::Excluded { .. } | schedule::Insert::Full { .. }) => {
                native.reset(key, Reset::Internal);
                let failure = if full {
                    Failure::Capacity {
                        stream: key,
                        active,
                        limit,
                    }
                } else {
                    Failure::Occupied { stream: key }
                };
                report.diagnostic(owner, app::Error::Application(failure));
                return Ok(());
            }
        };
        let mut vacant = match selected {
            ControlFlow::Break(entry) => {
                let code = match head {
                    Err(error) => error.code(),
                    Ok(_) if full => Code::ResourceExhausted,
                    Ok(_) => Code::Internal,
                };
                Self::fail::<G, E>(&mut self.io, entry, ready, native, code, limit);
                return Ok(());
            }
            ControlFlow::Continue(vacant) => vacant,
        };
        let head = match head {
            Ok(head) => head,
            Err(error) => {
                unsafe {
                    call::raw::State::write_status(vacant.as_mut_ptr(), error.code(), Phase::Head);
                    drop(vacant.assume_init(Some(schedule::WorkClass::Control)));
                }
                return Ok(());
            }
        };
        let deadline = match head.timeout() {
            Some(timeout) => match Positive::try_new(timeout) {
                Ok(timeout) => self.io.try_deadline(key, now, timeout),
                Err(_) => Err(Code::DeadlineExceeded),
            },
            None => Ok(()),
        };
        if let Err(code) = deadline {
            unsafe {
                call::raw::State::write_status(vacant.as_mut_ptr(), code, Phase::Head);
                drop(vacant.assume_init(Some(schedule::WorkClass::Control)));
            }
            return Ok(());
        }
        region::Token::scope(|token| {
            let mut vacant = MaybeUninit::new(vacant);
            let vacant = token.bind(unsafe { slot::raw::Vacant::new(&mut vacant).assume_init() });
            let ready = token.bind(ready);
            unsafe { G::begin_call(head, limits, vacant, ready, boundary) };
        });
        Ok(())
    }

    pub(in crate::server) fn fail<'bank, G, E: event::Evidence>(
        io: &mut state::raw::Io<'d>,
        mut entry: schedule::Occupied<
            '_,
            Key,
            call::raw::State<'d, Route, P, Code, T>,
            conn::DataBlock,
        >,
        ready: set::Entry<&set::State<Call, usize, 3>, Call, usize, 3>,
        native: &mut machine::Connection<
            'd, ServerRole, <&'bank Bank as Spec<'d, G>>::Fields,
            Shared<resident::State<'d>>, rules::RejectPush, E,
        >,
        code: Code,
        capacity: usize,
    ) where
        &'bank Bank: app::Spec<'d, G>,
    {
        let key = entry.key();
        io.cancel(key);
        if native.streams().headers().discard(key).is_continue() {
            entry.wake_egress();
        }
        let mut released = false;
        unsafe { io.clear_row(ready.index().raw(), entry.get_mut(), &mut released) };
        if released {
            io.work.released(capacity);
        }
        ready.clear(set::Id::at::<0>());
        ready.clear(set::Id::at::<1>());
        ready.clear(set::Id::at::<2>());
        let phase = match entry.get_mut() {
            call::raw::State::Input { .. } => Phase::Head,
            call::raw::State::Unary { phase, .. } | call::raw::State::Stream { phase, .. } => {
                match *phase {
                    Phase::Head => Phase::Head,
                    Phase::Body => Phase::Body,
                    Phase::Partial(()) => {
                        entry.discard();
                        native.reset(key, Reset::Internal);
                        return;
                    }
                }
            }
            call::raw::State::Status { phase, .. } => *phase,
        };
        let row = NonNull::from(entry.get_mut());
        unsafe {
            ptr::drop_in_place(row.as_ptr());
            call::raw::State::write_status(row, code, phase);
        }
        entry.activate(schedule::Activation::control(None));
    }

    pub(in crate::server) fn discard<'bank, G, E: event::Evidence>(
        io: &mut state::raw::Io<'d>,
        mut entry: schedule::Occupied<
            '_,
            Key,
            call::raw::State<'d, Route, P, Code, T>,
            conn::DataBlock,
        >,
        ready: set::Entry<&set::State<Call, usize, 3>, Call, usize, 3>,
        native: &mut machine::Connection<
            'd, ServerRole, <&'bank Bank as Spec<'d, G>>::Fields,
            Shared<resident::State<'d>>, rules::RejectPush, E,
        >,
        capacity: usize,
    ) where
        &'bank Bank: app::Spec<'d, G>,
    {
        io.cancel(entry.key());
        if native
            .streams()
            .headers()
            .discard(entry.key())
            .is_continue()
        {
            entry.wake_egress();
        }
        let mut released = false;
        unsafe { io.clear_row(ready.index().raw(), entry.get_mut(), &mut released) };
        if released {
            io.work.released(capacity);
        }
        ready.clear(set::Id::at::<0>());
        ready.clear(set::Id::at::<1>());
        ready.clear(set::Id::at::<2>());
        entry.discard();
    }
}

impl<'d, R, P: Iterator, T> Store<'d, R, P, T>
where
    for<'value> &'value P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
{
    pub(in crate::server) fn produce(
        io: &mut state::raw::Io<'d>,
        mut entry: schedule::Occupied<
            '_,
            Key,
            call::raw::State<'d, R, P, Code, T>,
            conn::DataBlock,
        >,
        ready: set::Entry<&set::State<Call, usize, 3>, Call, usize, 3>,
        limits: &Limits,
    ) {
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
            return;
        };
        let row = NonNull::from(entry.get_mut());
        unsafe {
            ptr::drop_in_place(row.as_ptr());
            call::raw::State::write_status(row, code, phase);
        }
        ready.clear(set::Id::at::<1>());
        ready.clear(set::Id::at::<2>());
        entry.activate(schedule::Activation::control(None));
    }

    pub(in crate::server) fn egress<'a, 'work, A, G, E, O, D, H>(
        &mut self,
        readyset: &set::State<Call, usize, 3>,
        read: &mut Read<'a, 'work, 'd, A, E, O, H, D, G>,
        released: bool,
    ) where
        E: event::Evidence,
        O: Copy,
        A: app::Spec<'d, G>,
        D: app::Diagnostic<A::Failure, O>,
        Read<'a, 'work, 'd, A, E, O, H, D, G>: Drain<'d, App = A, Router = G, Evidence = E>,
    {
        use depot::raw::Project as _;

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
        let mut released = false;
        let (rows, _) = {
            let mut round = rows.round::<false>();
            'round: while let Some((mut entry, advance)) = round.next() {
                let class = advance.class();
                let key = entry.key();
                let ready =
                    unsafe { readyset.project(index::Ordinal::new(links::Index::from(key).get())) };
                let index = ready.index().raw();
                'terminal: {
                    let (mut writer, error) = 'write: {
                        match class {
                            schedule::WorkClass::Control => {
                                let trailer;
                                let (fields, boundary): (&[Entry<'_>], _) = match unsafe {
                                    entry.get_mut().output()
                                } {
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
                                        unsafe {
                                            io.clear_row(index, entry.get_mut(), &mut released)
                                        };
                                        native.reset(key, Reset::Internal);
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
                                        unsafe {
                                            io.clear_row(index, entry.get_mut(), &mut released)
                                        };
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
                                let mut writer = match Writer::new(native, key) {
                                    Ok(writer) => writer,
                                    Err(error) => {
                                        unsafe {
                                            io.clear_row(index, entry.get_mut(), &mut released)
                                        };
                                        native.reset(key, Reset::Internal);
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
}
