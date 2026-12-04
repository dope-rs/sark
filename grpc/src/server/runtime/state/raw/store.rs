use crate::{
    Code, metadata,
    protocol::{request, section},
    server::{
        Connection, Marked, call,
        config::{Call, Limits},
        input,
        output::Phase,
        runtime::{run::Failure, state},
    },
};
use dope::core::driver::schedule::clock;
use o3::{
    base::{cell::region, time::Positive},
    buffer,
    depot::{
        self,
        index::{self, set},
        queue::links,
    },
    mem::slot,
};
use sark_core::{
    deadline::Book as _,
    manifold::{self, schedule, server::drain, stream::Boundary},
};
use sark_h2::{
    conn::{self, event},
    frame::numbers::ErrorCode,
    server::app,
    stream::Key,
};
use sark_http::field::metadata::section::rules::RawSelection;
use std::{
    mem::MaybeUninit,
    ops::ControlFlow,
    ptr::{self, NonNull},
};

type Row<'a, 'd, R, P, T> =
    schedule::Occupied<'a, Key, call::raw::State<'d, R, P, Code, T>, conn::DataBlock>;
type Ready<'a> = set::Entry<&'a Marked, Call, usize, 3>;

pub(in crate::server) struct Store<'d, R, P: Iterator, T = ()> {
    pub(in crate::server) rows:
        schedule::Runtime<Key, call::raw::State<'d, R, P, Code, T>, conn::DataBlock>,
    pub(in crate::server) io: state::raw::Io<'d>,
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
}

impl<'d, Route, P: Iterator, T> Store<'d, Route, P, T>
where
    for<'value> &'value P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
{
    /// # Safety
    /// The bitmap, connection, limits and owner belong to this connection's leased store.
    pub(in crate::server) unsafe fn initial<G, E, O, D>(
        &mut self,
        readyset: &Marked,
        native: &mut Connection<'d, E, impl RawSelection>,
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
                native.streams().cancel(key, ErrorCode::InternalError);
                return Ok(());
            }
            Err(schedule::Insert::Excluded { .. } | schedule::Insert::Full { .. }) => {
                native.streams().cancel(key, ErrorCode::InternalError);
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
                Self::fail(&mut self.io, entry, ready, native, code);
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

    unsafe fn ready(readyset: &Marked, key: Key) -> Ready<'_> {
        unsafe {
            depot::raw::Project::project(
                readyset,
                index::Ordinal::new(links::Index::from(key).get()),
            )
        }
    }

    fn clear<E: event::Evidence>(
        io: &mut state::raw::Io<'d>,
        entry: &mut Row<'_, 'd, Route, P, T>,
        ready: Ready<'_>,
        native: &mut Connection<'d, E, impl RawSelection>,
    ) {
        let key = entry.key();
        io.cancel(key);
        if native.streams().headers().discard(key).is_continue() {
            entry.wake_egress();
        }
        let mut released = false;
        unsafe { io.clear_row(ready.index().raw(), entry.get_mut(), &mut released) };
        if released {
            io.work.released(io.capacity.get());
        }
        ready.clear(set::Id::at::<0>());
        ready.clear(set::Id::at::<1>());
        ready.clear(set::Id::at::<2>());
    }

    fn fail<E: event::Evidence>(
        io: &mut state::raw::Io<'d>,
        mut entry: Row<'_, 'd, Route, P, T>,
        ready: Ready<'_>,
        native: &mut Connection<'d, E, impl RawSelection>,
        code: Code,
    ) {
        Self::clear(io, &mut entry, ready, native);
        let phase = match entry.get_mut() {
            call::raw::State::Input { .. } => Phase::Head,
            call::raw::State::Unary { phase, .. } | call::raw::State::Stream { phase, .. } => {
                match *phase {
                    Phase::Head => Phase::Head,
                    Phase::Body => Phase::Body,
                    Phase::Partial(()) => {
                        let key = entry.key();
                        entry.discard();
                        native.streams().cancel(key, ErrorCode::InternalError);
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

    /// # Safety
    /// Supply the original occupied row, IO, bitmap and native connection.
    pub(in crate::server) unsafe fn discard<E: event::Evidence>(
        io: &mut state::raw::Io<'d>,
        mut entry: Row<'_, 'd, Route, P, T>,
        readyset: &Marked,
        native: &mut Connection<'d, E, impl RawSelection>,
    ) {
        let ready = unsafe { Self::ready(readyset, entry.key()) };
        Self::clear(io, &mut entry, ready, native);
        entry.discard();
    }

    /// # Safety
    /// Supply the selected DATA row and the bitmap, IO and limits of its connection.
    pub(in crate::server) unsafe fn data<E: event::Evidence>(
        io: &mut state::raw::Io<'d>,
        mut entry: Row<'_, 'd, Route, P, T>,
        readyset: &Marked,
        native: &mut Connection<'d, E, impl RawSelection>,
        limits: &Limits,
        data: event::raw::DataPayload<'d>,
        boundary: Boundary,
    ) {
        let ready = unsafe { Self::ready(readyset, entry.key()) };
        if let call::raw::State::Input { input, .. } = entry.get_mut() {
            let limits = limits.input();
            match unsafe {
                io.stage(
                    ready.index().raw(),
                    input,
                    data,
                    boundary,
                    limits.stream_wire(),
                    limits.wire(),
                )
            } {
                Ok(true) => ready.set(set::Id::at::<0>()),
                Ok(false) => {}
                Err(code) => Self::fail(io, entry, ready, native, code),
            }
        } else {
            drop(data);
        }
    }

    /// # Safety
    /// The row, bitmap, IO and carrier belong to this trailer's connection.
    pub(in crate::server) unsafe fn trailers<E: event::Evidence>(
        io: &mut state::raw::Io<'d>,
        mut entry: Row<'_, 'd, Route, P, T>,
        readyset: &Marked,
        native: &mut Connection<'d, E, impl RawSelection>,
        raw: section::Owner,
        boundary: Boundary,
    ) {
        let ready = unsafe { Self::ready(readyset, entry.key()) };
        match request::Head::trailers(raw) {
            Err(error) => Self::fail(io, entry, ready, native, error.code()),
            Ok(trailers) => {
                if let call::raw::State::Input { input, .. } = entry.get_mut()
                    && matches!(boundary, Boundary::End)
                {
                    input.trailers = T::from(trailers);
                    input.boundary = Boundary::End;
                    ready.set(set::Id::at::<0>());
                }
            }
        }
    }

    /// # Safety
    /// The connection and bitmap are this store's original owners.
    pub(in crate::server) unsafe fn expire<E: event::Evidence>(
        &mut self,
        readyset: &Marked,
        native: &mut Connection<'d, E, impl RawSelection>,
        now: clock::Moment<'d>,
        events: &mut drain::Events<'_, 'd>,
    ) -> ControlFlow<()> {
        while let Some(book) = &mut self.io.call_deadlines {
            if !matches!(book.peek(), Some((_, item)) if item.at <= now) {
                break;
            }
            let Some(_permit) = events.permit() else {
                return ControlFlow::Break(());
            };
            let Some(item) = book.pop_due(now.into()) else {
                native.control().goaway(ErrorCode::InternalError);
                continue;
            };
            if let Some(entry) = self.rows.entry(item.key) {
                let ready = unsafe { Self::ready(readyset, entry.key()) };
                Self::fail(&mut self.io, entry, ready, native, Code::DeadlineExceeded);
            }
        }
        ControlFlow::Continue(())
    }

    /// # Safety
    /// Use this store's original bitmap, limits and event budget.
    pub(in crate::server) unsafe fn semantic<G, E>(
        &mut self,
        readyset: &Marked,
        native: &mut Connection<'d, E, impl RawSelection>,
        limits: &Limits,
        events: &mut drain::Events<'_, 'd>,
    ) -> ControlFlow<()>
    where
        E: event::Evidence,
        G: call::raw::Application<'d, Call = call::raw::State<'d, Route, P, Code, T>>,
    {
        let Some(_permit) = events.permit() else {
            return ControlFlow::Break(());
        };
        let Some(selected) = set::Entry::take_front(readyset, set::Id::at::<0>()) else {
            native.control().goaway(ErrorCode::InternalError);
            return ControlFlow::Break(());
        };
        let ready = selected.into_entry();
        let index = ready.index().raw();
        let Some(mut entry) = self.rows.entry_at_mut(index) else {
            native.control().goaway(ErrorCode::InternalError);
            return ControlFlow::Break(());
        };
        let input = unsafe { entry.get_mut().input() };
        match unsafe { self.io.step(index, input, limits.input().messages()) } {
            Ok(input::Turn::Idle) => {}
            Ok(input::Turn::Pending) => ready.set(set::Id::at::<0>()),
            Ok(input::Turn::Complete) => {
                region::Token::scope(|token| {
                    let call = token.bind(slot::raw::Vacant::new(unsafe {
                        &mut *ptr::from_mut(entry.get_mut()).cast::<MaybeUninit<_>>()
                    }));
                    let ready = token.bind(ready);
                    let io = token.bind(&mut self.io);
                    unsafe { G::respond_call(call, ready, io, limits) };
                });
                entry.activate(schedule::Activation::control(None));
            }
            Err(code) => Self::fail(&mut self.io, entry, ready, native, code),
        }
        ControlFlow::Continue(())
    }
}
