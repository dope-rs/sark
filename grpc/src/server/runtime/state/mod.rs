use crate::{
    Code,
    protocol::{request, section},
    server::{
        Bank, Lease, call,
        config::{Call, Limits},
        output::Phase,
        runtime::run::Failure,
    },
};
use dope::core::driver::schedule::clock;
use o3::{
    base::{cell::region, time::Positive},
    depot::index::{self, set},
    mem::slot,
};
use sark_core::{
    deadline::{self, Book as _},
    manifold::{schedule, server::Connection as _, stream::Boundary},
};
use sark_h2::{
    conn::{self, event},
    server::{app, runtime::Connection},
    stream::Key,
};
use std::{mem::MaybeUninit, ops::ControlFlow, ptr::NonNull};

mod error;
pub(in crate::server) mod lanes;
pub(in crate::server) mod storage;
mod store;
pub use error::Error;
use storage::raw::Lazy;
pub use store::{Io, Store};

pub struct State<'bank, 'd, Route, P: Iterator, T = ()> {
    pub(in crate::server) storage: Lazy<Store<'d, Route, P, T>>,
    pub(in crate::server) active: Lease<'bank>,
}

impl<'d, Route, P: Iterator, T> Store<'d, Route, P, T>
where
    for<'value> &'value P::Item: o3::buffer::raw::Initializer,
    T: Default + From<crate::metadata::Decoded>,
{
    pub(in crate::server) fn deadline(&self) -> Option<clock::Deadline<'d>> {
        self.io
            .call_deadlines
            .as_ref()?
            .peek()
            .map(|(_, item)| item.at)
    }

    pub(in crate::server) fn is_quiescent(&self, readiness: &set::State<Call, usize, 3>) -> bool {
        self.rows.is_empty()
            && self.io.input.is_empty()
            && self.io.output_messages == 0
            && self.io.output_bytes == 0
            && readiness.get::<0>().is_empty()
            && readiness.get::<1>().is_empty()
            && readiness.get::<2>().is_empty()
            && self.deadline().is_none()
    }

    pub(in crate::server) fn initial<'bank, G, E, O, D>(
        &mut self,
        readiness: &set::State<Call, usize, 3>,
        native: &mut Connection<'d, &'bank Bank, E, G>,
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
        G: app::Application<
                'd,
                Call = call::State<'d, Route, P, Code, T>,
                CallHead = request::Head,
                CallIo = Io<'d>,
                CallIndex = Call,
                CallLimits = Limits,
            >,
        D: app::Diagnostic<Failure, O>,
    {
        // This is the existing initial dynamic check; subsequent projections reuse the selected row.
        let ready = match readiness.try_entry(index::Ordinal::new(
            sark_core::manifold::raw::Key::slot(key),
        )) {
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
                native.reset(key, sark_core::manifold::client::event::Reset::Internal);
                return Ok(());
            }
            Err(schedule::Insert::Excluded { .. } | schedule::Insert::Full { .. }) => {
                native.reset(key, sark_core::manifold::client::event::Reset::Internal);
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
                    call::raw::write_status(vacant.as_mut_ptr(), error.code(), Phase::Head);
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
                call::raw::write_status(vacant.as_mut_ptr(), code, Phase::Head);
                drop(vacant.assume_init(Some(schedule::WorkClass::Control)));
            }
            return Ok(());
        }
        region::Token::scope(|token| {
            let mut vacant = MaybeUninit::new(vacant);
            // SAFETY: the initialized stack vacancy transfers its sole destructor to this slot.
            let vacant = token.bind(unsafe { slot::raw::Vacant::new(&mut vacant).assume_init() });
            let ready = token.bind(ready);
            // SAFETY: this vacancy and ready entry were selected from the same Lease/rows root.
            unsafe { G::begin_call(head, limits, vacant, ready, boundary) };
        });
        Ok(())
    }

    pub(in crate::server) fn fail<'bank, G, E: event::Evidence>(
        io: &mut Io<'d>,
        mut entry: schedule::Occupied<'_, Key, call::State<'d, Route, P, Code, T>, conn::DataBlock>,
        ready: set::Entry<&set::State<Call, usize, 3>, Call, usize, 3>,
        native: &mut Connection<'d, &'bank Bank, E, G>,
        code: Code,
        capacity: usize,
    ) where
        &'bank Bank: app::Spec<'d, G>,
    {
        let key = entry.key();
        io.cancel_deadline(key);
        if native.streams().headers().discard(key) {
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
        // Cleanup leaves the original phase unchanged; inspect it after its field loans end.
        let phase = match entry.get_mut() {
            call::State::Input { .. } => Phase::Head,
            call::State::Unary { phase, .. } | call::State::Stream { phase, .. } => match *phase {
                Phase::Head => Phase::Head,
                Phase::Body => Phase::Body,
                Phase::Partial(()) => {
                    entry.discard();
                    native.reset(key, sark_core::manifold::client::event::Reset::Internal);
                    return;
                }
            },
            call::State::Status { phase, .. } => *phase,
        };
        let row = NonNull::from(entry.get_mut());
        unsafe {
            std::ptr::drop_in_place(row.as_ptr());
            call::raw::write_status(row, code, phase);
        }
        entry.activate(schedule::Activation::control(None));
    }

    pub(in crate::server) fn discard<'bank, G, E: event::Evidence>(
        io: &mut Io<'d>,
        mut entry: schedule::Occupied<'_, Key, call::State<'d, Route, P, Code, T>, conn::DataBlock>,
        ready: set::Entry<&set::State<Call, usize, 3>, Call, usize, 3>,
        native: &mut Connection<'d, &'bank Bank, E, G>,
        capacity: usize,
    ) where
        &'bank Bank: app::Spec<'d, G>,
    {
        io.cancel_deadline(entry.key());
        if native.streams().headers().discard(entry.key()) {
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

impl<'d> Io<'d> {
    fn try_deadline(
        &mut self,
        key: Key,
        now: clock::Moment<'d>,
        timeout: Positive,
    ) -> Result<(), Code> {
        let at = match now.try_add(timeout.get()) {
            Ok(at) => at,
            Err(_) => return Err(Code::Internal),
        };
        let book = match &mut self.call_deadlines {
            Some(book) => book,
            slot @ None => {
                let book = match deadline::Exact::try_new(self.deadline_capacity) {
                    Ok(book) => book,
                    Err(_) => return Err(Code::Internal),
                };
                slot.insert(book)
            }
        };
        match book.schedule(key, deadline::Scheduled::expire(at, deadline::Phase::Total)) {
            Ok(()) => Ok(()),
            Err(_) => Err(Code::Internal),
        }
    }
}
