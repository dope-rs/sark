use dope::core::driver::schedule::clock;
use o3::{
    base::time::Positive,
    buffer::segments::source,
    depot::{capacity, index::set, queue::pool},
};
use sark_core::manifold::server::Connection as _;
use sark_core::{
    deadline::{self, Book},
    manifold::{client::event::Reset, schedule},
};
use sark_h2::{
    conn::{self, event},
    server::app::{self, Capacity},
    stream::Key,
};

use crate::server::{
    call, calls,
    config::Limits,
    egress,
    runtime::{
        Connection,
        run::{Failure, Fault},
        state::{self, active, lanes},
    },
    service::timers,
};

pub struct Store<'r, 'd, T, P: timers::Policy> {
    pub(in crate::server::runtime) calls:
        schedule::Runtime<Key, call::State<'r, 'd, T>, conn::DataBlock>,
    pub(in crate::server::runtime) io: Io<'r, 'd, P>,
}

pub(in crate::server::runtime) struct Io<'r, 'd, P: timers::Policy> {
    pub(in crate::server::runtime) input: calls::Input<'d>,
    pub(in crate::server::runtime) egress: egress::Store,
    pub(in crate::server::runtime) segments: source::Pool<'d>,
    pub(in crate::server::runtime) output_deadlines: P::State<'r, 'd>,
    pub(in crate::server::runtime) work: lanes::Schedule,
    pub(in crate::server::runtime) egress_released: bool,
    pub(in crate::server::runtime) deadline_capacity: capacity::Count,
    pub(in crate::server::runtime) call_deadlines:
        Option<deadline::Exact<Key, clock::Deadline<'d>>>,
}

pub(in crate::server::runtime) fn try_deadline<'d>(
    book: &mut Option<deadline::Exact<Key, clock::Deadline<'d>>>,
    capacity: capacity::Count,
    stream: Key,
    now: clock::Moment<'d>,
    timeout: Positive,
) -> Result<(), crate::Status> {
    let at = now.try_add(timeout.get())?;
    let book = match book {
        Some(book) => book,
        slot @ None => slot.insert(deadline::Exact::try_new(capacity)?),
    };
    book.schedule(
        stream,
        deadline::Scheduled::expire(at, deadline::Phase::Total),
    )?;
    Ok(())
}

impl<'r, 'd, T, P> Store<'r, 'd, T, P>
where
    P: state::Timing<'d>,
{
    pub(in crate::server::runtime) fn retire<E: event::Evidence>(
        &mut self,
        conn: &mut Connection<'d, E>,
    ) {
        let capacity = self.calls.capacity();
        for index in 0..capacity {
            let Some(slot) = self.calls.entry_at_mut(index) else {
                continue;
            };
            self.io.cancel_time(slot.key());
            drop(self.io.remove(slot, conn, capacity));
        }
        self.io.egress_released = false;
    }

    pub(in crate::server::runtime) fn try_new(
        limits: &Limits,
        cap: Capacity,
        buffered: bool,
    ) -> Result<Self, state::Error> {
        let times = P::try_new(cap.streams()).map_err(state::Error::Deadlines)?;
        let input = limits.input();
        let output = limits.output();
        let chunks = capacity::Count::new(cap.data());
        let messages = if buffered {
            pool::Plan::from_counts(input.count(), cap.streams())
        } else {
            pool::Plan::from_counts(capacity::Count::new(0), capacity::Count::new(0))
        };
        Ok(Self {
            calls: schedule::Runtime::try_bounded(cap.streams(), cap.streams())
                .map_err(state::Error::Storage)?,
            io: Io {
                input: calls::Input::try_new(cap.streams(), chunks, messages)
                    .map_err(state::Error::Storage)?,
                egress: egress::Store::try_new(
                    cap.streams(),
                    capacity::Count::new(output.messages.get()),
                    output.wire_bytes(),
                    limits.message_bytes,
                )
                .map_err(state::Error::Storage)?,
                segments: source::Pool::try_new(o3::buffer::segments::Plan {
                    segments: input.segments(),
                    chains: input.segments() / 2,
                })
                .map_err(state::Error::Storage)?,
                output_deadlines: times,
                work: lanes::Schedule::default(),
                egress_released: false,
                deadline_capacity: cap.streams(),
                call_deadlines: None,
            },
        })
    }

    pub(in crate::server::runtime) fn is_quiescent(&self, active: &active::Signals) -> bool {
        self.calls.is_empty()
            && self.io.input.is_empty()
            && self.io.egress.is_quiescent()
            && active.is_quiescent()
            && self.io.segments.available() == self.io.segments.capacity()
            && self.deadline().is_none()
    }

    pub(in crate::server::runtime) fn deadline(&self) -> Option<clock::Deadline<'d>> {
        self.io.call_deadlines
            .as_ref()?
            .peek()
            .map(|(_, item)| item.at)
    }

    pub(in crate::server::runtime) fn pop_deadline(
        &mut self,
        now: clock::Moment<'d>,
    ) -> Option<Key> {
        self.io.call_deadlines
            .as_mut()?
            .pop_due(now.into())
            .map(|item| item.key)
    }



    pub(in crate::server::runtime) fn poll_output(
        &mut self,
        active: &active::Signals,
    ) -> Option<usize> {
        let blocked = active.blocked(self.io.work.waiting, self.io.work.retries);
        let ready = if self.io.work.retry_next && blocked.is_some() {
            None
        } else {
            active.pop::<1>()
        };
        let index = match ready {
            Some(entry) => {
                self.io.work.retry_next = true;
                entry.index().raw()
            }
            None => {
                let entry = blocked?;
                self.io.work.retry_next = false;
                let index = entry.index().raw();
                let rows = if index >= self.io.work.waiting {
                    index - self.io.work.waiting + 1
                } else {
                    active.capacity() - self.io.work.waiting + index + 1
                };
                self.io.work.retries -= rows;
                entry.clear(set::Id::at::<2>());
                let next = index + 1;
                self.io.work.waiting = if next == active.capacity() { 0 } else { next };
                index
            }
        };
        Some(index)
    }




}

impl<'r, 'd, P: state::Timing<'d>> Io<'r, 'd, P> {
    fn cancel_time(&mut self, key: Key) {
        if let Some(book) = &mut self.call_deadlines {
            book.cancel(key);
        }
    }

    fn release<T>(
        &mut self,
        slot: &mut schedule::Occupied<'_, Key, call::State<'r, 'd, T>, conn::DataBlock>,
        released: egress::Release,
        capacity: usize,
    ) {
        if released.prepared {
            slot.wake_egress();
        }
        if released.output {
            self.work.retries = capacity;
        }
    }

    fn remove_call<'a, T, E: event::Evidence>(
        &mut self,
        mut slot: schedule::Occupied<'a, Key, call::State<'r, 'd, T>, conn::DataBlock>,
        conn: &mut Connection<'d, E>,
    ) -> Option<schedule::Occupied<'a, Key, call::State<'r, 'd, T>, conn::DataBlock>> {
        // SAFETY: slot retains this input store's original admitted value and row.
        match unsafe { self.input.release_record(slot.get_mut()) } {
            Ok(()) => {
                slot.discard();
                None
            }
            Err(_) => {
                conn.fail();
                Some(slot)
            }
        }
    }

    fn remove<'a, T, E: event::Evidence>(
        &mut self,
        mut slot: schedule::Occupied<'a, Key, call::State<'r, 'd, T>, conn::DataBlock>,
        conn: &mut Connection<'d, E>,
        capacity: usize,
    ) -> Option<schedule::Occupied<'a, Key, call::State<'r, 'd, T>, conn::DataBlock>> {
        let key = slot.key();
        // SAFETY: slot retains this output store's original admitted row.
        match unsafe { self.egress.remove(key, conn) } {
            Ok(released) => self.release(&mut slot, released, capacity),
            Err(_) => conn.fail(),
        }
        self.remove_call(slot, conn)
    }

    pub(in crate::server::runtime) fn discard<T, E: event::Evidence>(
        &mut self,
        mut slot: schedule::Occupied<'_, Key, call::State<'r, 'd, T>, conn::DataBlock>,
        conn: &mut Connection<'d, E>,
        capacity: usize,
    ) {
        let entry = slot.get_mut().entry;
        self.cancel_time(entry.key());
        P::cancel(&mut self.output_deadlines, entry);
        drop(self.remove(slot, conn, capacity));
    }

    pub(in crate::server::runtime) fn send_error<
        'a, T, E: event::Evidence, O: Copy, R: app::Diagnostic<Failure, O>,
    >(
        &mut self,
        mut slot: schedule::Occupied<'a, Key, call::State<'r, 'd, T>, conn::DataBlock>,
        conn: &mut Connection<'d, E>,
        status: crate::Status,
        capacity: usize,
        owner: O,
        report: &mut R,
    ) -> Option<schedule::Occupied<'a, Key, call::State<'r, 'd, T>, conn::DataBlock>> {
        let entry = slot.get_mut().entry;
        let key = entry.key();
        self.cancel_time(key);
        P::cancel(&mut self.output_deadlines, entry);
        // SAFETY: slot retains this output store's original admitted row.
        let (released, retained) = match unsafe { self.egress.fail(key, conn, status) } {
            Ok(next) => next,
            Err(fault) => {
                let slot = self.remove(slot, conn, capacity);
                conn.reset(key, Reset::Internal);
                report.diagnostic(owner, Failure::from_output(key, egress::Error::Fault(fault)));
                return slot;
            }
        };
        self.release(&mut slot, released, capacity);
        if !retained {
            let slot = self.remove_call(slot, conn);
            conn.reset(key, Reset::Internal);
            return slot;
        }
        let result = match slot.get_mut().occupied() {
            Some(live) => {
                // SAFETY: live and both input pools still belong to this original call row.
                unsafe { self.input.finish(key, live) }
            }
            None => Ok(()),
        };
        match result {
            Ok(()) => {
                slot.activate(schedule::Activation::control(None));
                Some(slot)
            }
            Err(error) => {
                let slot = self.remove(slot, conn, capacity);
                conn.reset(key, Reset::Internal);
                report.diagnostic(
                    owner, Failure::from_output(
                        key, egress::Error::Fault(Fault::Response(error.status())),
                    ),
                );
                slot
            }
        }
    }
}
