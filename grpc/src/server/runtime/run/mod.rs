//! gRPC server runtime over H2 stream identities.
use std::ops::ControlFlow;

pub use dope::core::driver::schedule::clock;
pub use sark_core::{
    decode,
    manifold::{
        schedule,
        server::{self, Connection as _, drain, timing},
        stream::{Boundary, Message, Section},
    },
};
pub use sark_h2::{
    INGRESS_RETENTION,
    conn::{self, event},
    server::{
        app,
        task::service::{Retention, Select},
    },
    stream::Key,
};
pub use sark_http::field::metadata::section::state::{RetainedHead, Selected as SelectedHead};

use crate::{
    details,
    protocol::section,
    server::{
        Bank, egress,
        runtime::{
            Connection,
            state::{self, active},
        },
        service::handler,
    },
};

mod drive;
pub use super::state::lanes::Kind as Plane;
pub use crate::server::call::input::Turn as Input;
pub use drive::{Application, Business, Mode, RequestResult, Scan};

/// An exact local response failure.
#[derive(Debug)]
pub enum Fault {
    Accounting,
    Credit(details::Credit),
    Protocol,
    Response(crate::Status),
}

/// An exact local failure observed by the server host.
#[derive(Debug)]
pub enum Failure {
    Build(state::Error),
    Readiness(active::Error),
    Output { stream: Key, cause: Fault },
}

impl Failure {
    pub(in crate::server) fn from_output(
        stream: Key,
        error: egress::Error<conn::Error>,
    ) -> app::Error<Self> {
        match error {
            egress::Error::Write(error) => app::Error::Connection(error),
            egress::Error::Fault(cause) => app::Error::Application(Self::Output { stream, cause }),
        }
    }
}

pub struct Start<'a, 'r, 's, 'd, T> {
    record: &'a mut crate::server::call::State<'r, 'd, T>,
    reply: &'a mut crate::server::service::Response<'s>,
    limit: usize,
}

impl<'r, 's, 'd, T> Start<'_, 'r, 's, 'd, T> {
    pub fn entry(&self) -> active::Entry<'r> {
        self.record.entry
    }

    pub fn response(&mut self) -> &mut crate::server::service::Response<'s> {
        self.reply
    }

    pub fn finish(
        self,
        handler: T,
        head: Option<crate::protocol::request::Head>,
        production: handler::Production,
    ) {
        let output = if self.reply.is_finished() {
            handler::Production::Idle
        } else {
            production
        };
        // SAFETY: only the private initial issuer creates Start, from its empty record.
        let place = unsafe { o3::mem::raw::vacancy(&mut self.record.value) };
        let _ = place.insert(crate::server::call::Active {
            input: Some(crate::server::call::input::Input::new(head, self.limit)),
            handler,
            output,
        });
    }
}

struct Selected<'a, 'r, 'd, T, P: crate::server::service::timers::Policy> {
    slot: schedule::Occupied<'a, Key, crate::server::call::State<'r, 'd, T>, conn::DataBlock>,
    io: &'a mut state::Io<'r, 'd, P>,
}

struct Context<'a, 'r, 'd, T, P: crate::server::service::timers::Policy> {
    live: o3::mem::raw::Occupied<'a, crate::server::call::Active<'d, T>>,
    entry: active::Entry<'r>,
    io: &'a mut state::Io<'r, 'd, P>,
}

struct Incoming<'a, 'r, 'd, P: crate::server::service::timers::Policy> {
    input: &'a mut crate::server::call::input::Input<'d>,
    entry: active::Entry<'r>,
    io: &'a mut state::Io<'r, 'd, P>,
}

impl<'a, 'r, 'd, T, P: state::Timing<'d>> Selected<'a, 'r, 'd, T, P> {
    fn new(
        slot: schedule::Occupied<'a, Key, crate::server::call::State<'r, 'd, T>, conn::DataBlock>,
        io: &'a mut state::Io<'r, 'd, P>,
    ) -> Self {
        Self { slot, io }
    }

    fn wake_input(&mut self) {
        self.slot.get_mut().entry.app();
    }
    fn wake_output(&mut self) {
        self.slot.get_mut().entry.output();
    }
    fn block_output(&mut self) {
        self.slot.get_mut().entry.block();
    }

    fn handler(&mut self) -> Option<&mut T> {
        self.slot.get_mut().active().map(|call| &mut call.handler)
    }

    fn trailers(
        &mut self,
        head: crate::protocol::section::Owner,
        boundary: sark_core::manifold::stream::Boundary,
    ) -> Result<(), crate::Status> {
        let trailers = crate::protocol::request::Head::trailers(head)?;
        let record = self.slot.get_mut();
        let entry = record.entry;
        if let Some(input) = record.active().and_then(|call| call.input.as_mut()) {
            input.trailers = trailers;
            if matches!(boundary, sark_core::manifold::stream::Boundary::End) {
                input.data.end();
                entry.app();
            }
        }
        Ok(())
    }

    fn data<D: sark_core::manifold::stream::Payload<'d, Permit = event::Permit>>(
        &mut self,
        data: D,
        boundary: sark_core::manifold::stream::Boundary,
        limits: crate::server::config::Input,
    ) -> Result<(), crate::Status> {
        let record = self.slot.get_mut();
        let entry = record.entry;
        let Some(input) = record.active().and_then(|call| call.input.as_mut()) else {
            return Ok(());
        };
        // SAFETY: this original call slot and the input pool retain the same admitted row.
        if unsafe {
            self.io.input.stage(
                entry.key(),
                input,
                crate::message::DataChunk::new(data),
                boundary,
                limits.stream_wire(),
                limits.wire(),
            )
        }? {
            entry.app();
        }
        Ok(())
    }

    fn cancel_output_timer(&mut self) {
        if let Some(times) = P::timers(&mut self.io.output_deadlines) {
            times.cancel(self.slot.get_mut().entry);
        }
    }

    fn discard<E: event::Evidence>(self, conn: &mut Connection<'d, E>) {
        let capacity = self.io.deadline_capacity.get();
        self.io.discard(self.slot, conn, capacity);
    }

    fn fail<E: event::Evidence, O: Copy, R: app::Diagnostic<Failure, O>>(
        self,
        conn: &mut Connection<'d, E>,
        status: crate::Status,
        owner: O,
        report: &mut R,
    ) -> Option<Self> {
        let capacity = self.io.deadline_capacity.get();
        match self
            .io
            .send_error(self.slot, conn, status, capacity, owner, report)
        {
            Some(slot) => Some(Self { slot, io: self.io }),
            None => None,
        }
    }

    fn end(&mut self, boundary: sark_core::manifold::stream::Boundary) {
        let record = self.slot.get_mut();
        let entry = record.entry;
        if matches!(boundary, sark_core::manifold::stream::Boundary::End)
            && let Some(input) = record.active().and_then(|call| call.input.as_mut())
        {
            input.data.end();
            entry.app();
        }
    }

    fn context(&mut self) -> Result<Context<'_, 'r, 'd, T, P>, crate::Status> {
        let record = self.slot.get_mut();
        let entry = record.entry;
        let live = record
            .occupied()
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, crate::Reason::CallState))?;
        Ok(Context {
            live,
            entry,
            io: self.io,
        })
    }

    fn activate(&mut self, work: Option<schedule::WorkClass>) {
        self.slot.activate(schedule::Activation::ready(work));
    }
}

impl<'r, 'd, T, P: state::Timing<'d>> Context<'_, 'r, 'd, T, P> {
    fn entry(&self) -> active::Entry<'r> {
        self.entry
    }

    fn handler(&mut self) -> &mut T {
        &mut self.live.get_mut().handler
    }

    fn incoming(&mut self) -> Result<(&mut T, Incoming<'_, 'r, 'd, P>), crate::Status> {
        let call = self.live.get_mut();
        let input = call
            .input
            .as_mut()
            .ok_or_else(|| crate::server::calls::Error::State.status())?;
        Ok((
            &mut call.handler,
            Incoming {
                input,
                entry: self.entry,
                io: self.io,
            },
        ))
    }

    fn end_input(&mut self) {
        self.live.get_mut().input = None;
    }

    fn production(&self) -> crate::server::service::handler::Production {
        self.live.get().output
    }

    fn producing(&mut self) {
        self.live.get_mut().output = crate::server::service::handler::Production::Ready;
    }

    fn cancel_timer(&mut self) {
        P::cancel(&mut self.io.output_deadlines, self.entry);
    }

    fn cancel_output_timer(&mut self) {
        if let Some(times) = P::timers(&mut self.io.output_deadlines) {
            times.cancel(self.entry);
        }
    }

    fn finish(self) -> Result<(), crate::Status> {
        // SAFETY: the consumed active loan and both input pools belong to this call.
        unsafe { self.io.input.finish(self.entry.key(), self.live) }
            .map_err(crate::server::calls::Error::status)
    }
}

impl<'r, 'd, P: state::Timing<'d>> Incoming<'_, 'r, 'd, P> {
    fn step(
        &mut self,
        max_messages: usize,
    ) -> Result<crate::server::call::input::Turn<'d>, crate::Status> {
        // SAFETY: the live call keeps the same admitted row throughout this loan.
        unsafe {
            self.io.input.deframe(
                self.entry.key(),
                self.input,
                &self.io.segments,
                max_messages,
            )
        }
    }

    fn release_live(&mut self, bytes: usize) -> Result<(), crate::Status> {
        self.io
            .input
            .release_live(self.input, bytes)
            .map_err(crate::server::calls::Error::status)
    }

    fn pending(&mut self) -> bool {
        // SAFETY: the live call keeps the same admitted input row.
        unsafe { self.io.input.has_input(self.entry.key(), self.input) }
    }

    fn release(&mut self) -> Result<(), crate::Status> {
        // SAFETY: the live call keeps the same admitted input row.
        unsafe {
            self.io
                .input
                .data
                .bind(sark_core::manifold::raw::Key::slot(self.entry.key()))
        }
        .try_release(self.input)?;
        Ok(())
    }

    fn head(&mut self) -> Option<crate::protocol::request::Head> {
        self.input.head.take()
    }

    fn take_trailers(&mut self) -> crate::metadata::Decoded {
        std::mem::take(&mut self.input.trailers)
    }
}

struct Root<'a, 'r, 'd, T, P: crate::server::service::timers::Policy> {
    store: &'a mut state::Store<'r, 'd, T, P>,
    active: &'r active::Signals,
}

impl<'r, S> state::State<'r, S> {
    pub fn wake<'d, T, P: state::Timing<'d>>(&mut self, wake: schedule::Wake<Key>) -> bool
    where
        S: state::storage::Storage<'r, 'd, T, P>,
    {
        match self.storage.entry() {
            ControlFlow::Continue(store) => store.calls.wake(wake) != 0,
            ControlFlow::Break(_) => false,
        }
    }

    pub fn released<'d, T, P: state::Timing<'d>>(&mut self)
    where
        S: state::storage::Storage<'r, 'd, T, P>,
    {
        if let ControlFlow::Continue(store) = self.storage.entry() {
            store.io.egress_released = true;
        }
    }

    pub fn activity<'d, T, P: state::Timing<'d>>(&self) -> schedule::Quiescence
    where
        S: state::storage::Storage<'r, 'd, T, P>,
    {
        match self.storage.get() {
            Some(store) => P::activity(store, store.is_quiescent(self.active.get())),
            None => schedule::Quiescence::Quiet,
        }
    }

    pub fn deadline<'d, T, P: state::Timing<'d>>(&self) -> Option<clock::Deadline<'d>>
    where
        S: state::storage::Storage<'r, 'd, T, P>,
    {
        let store = self.storage.get()?;
        match (store.deadline(), P::deadline(&store.io.output_deadlines)) {
            (Some(left), Some(right)) => Some(left.min(right)),
            (left, right) => left.or(right),
        }
    }

    pub fn try_new<'d, T, P: state::Timing<'d>>(
        bank: &'r Bank,
        capacity: app::Capacity,
        buffered: bool,
    ) -> Result<Self, state::Error>
    where
        S: state::storage::Storage<'r, 'd, T, P>,
    {
        let active = bank.try_take(capacity)?;
        let storage = S::try_new(&bank.limits, capacity, buffered)?;
        Ok(Self { storage, active })
    }
}

impl<'r, 'd, T, P: Mode<'d>> Root<'_, 'r, 'd, T, P> {
    fn due(&self, now: clock::Moment<'d>) -> bool {
        self.store.deadline().is_some_and(|at| at <= now)
    }

    fn expire<E: event::Evidence>(
        &mut self,
        now: clock::Moment<'d>,
        conn: &mut Connection<'d, E>,
    ) -> Option<Selected<'_, 'r, 'd, T, P>> {
        let key = match self.store.pop_deadline(now) {
            Some(key) => key,
            None => {
                conn.fail();
                return None;
            }
        };
        let slot = self.store.calls.entry(key)?;
        Some(Selected::new(slot, &mut self.store.io))
    }

    fn released(&mut self) -> bool {
        std::mem::take(&mut self.store.io.egress_released)
    }

    fn pending<O, B: Business<'r, 'd, O>, E: event::Evidence>(
        &self,
        now: clock::Moment<'d>,
        conn: &mut Connection<'d, E>,
    ) -> bool {
        conn.has_event()
            || self.due(now)
            || self.store.io.egress_released
            || (B::TASKS && self.active.has_work())
            || (B::COMPLETION.is_none()
                && P::has_output(
                    now,
                    &self.store.io.output_deadlines,
                    self.active,
                    self.store.io.work.waiting,
                    self.store.io.work.retries,
                ))
            || self.store.calls.has_runnable()
    }

    fn scan<O, B: Business<'r, 'd, O>>(&self) -> Scan {
        Scan::new::<O, B>(self.store.io.work.plane)
    }

    fn next<O, B: Business<'r, 'd, O>, E: event::Evidence>(
        &self,
        scan: &mut Scan,
        now: clock::Moment<'d>,
        conn: &mut Connection<'d, E>,
    ) -> Option<Plane<B::Completion>> {
        scan.next::<O, _, P, _, B>(self.store, self.active, now, conn)
    }

    fn select<O, B: Business<'r, 'd, O>>(&mut self, plane: Plane<B::Completion>) {
        self.store.io.work.plane = plane.next(B::TASKS, B::COMPLETION.is_some());
    }

    fn ready<const PLANE: usize>(&mut self) -> Result<Selected<'_, 'r, 'd, T, P>, crate::Status> {
        let entry = self
            .active
            .pop::<PLANE>()
            .ok_or_else(|| crate::server::calls::Error::State.status())?;
        let slot = self
            .store
            .calls
            .entry_at_mut(entry.index().raw())
            .ok_or_else(|| crate::server::calls::Error::State.status())?;
        Ok(Selected::new(slot, &mut self.store.io))
    }

    fn producing(
        &mut self,
        now: clock::Moment<'d>,
    ) -> Result<Selected<'_, 'r, 'd, T, P>, crate::Status> {
        if let Some(key) = P::due(now, &mut self.store.io.output_deadlines)
            && let Some(record) = self.store.calls.get(key)
            && matches!(record.production(), Some(handler::Production::Ready))
        {
            record.entry.output();
        }
        let index = self
            .store
            .poll_output(self.active)
            .ok_or_else(|| crate::server::calls::Error::State.status())?;
        let slot = self
            .store
            .calls
            .entry_at_mut(index)
            .ok_or_else(|| crate::server::calls::Error::State.status())?;
        Ok(Selected::new(slot, &mut self.store.io))
    }

    fn capacity(&self) -> usize {
        self.store.calls.capacity()
    }

    fn call(&mut self, index: usize) -> Option<Selected<'_, 'r, 'd, T, P>> {
        let slot = self.store.calls.entry_at_mut(index)?;
        Some(Selected::new(slot, &mut self.store.io))
    }

    fn close<E: event::Evidence>(self, conn: &mut Connection<'d, E>) {
        self.active.clear();
        self.store.retire(conn);
        if matches!(
            P::activity(self.store, self.store.is_quiescent(self.active)),
            schedule::Quiescence::Busy
        ) {
            conn.fail();
        }
    }
}

pub fn is_grpc(head: &section::Owner) -> bool {
    head.iter().any(|field| {
        field.name == b"content-type"
            && (field.value == b"application/grpc" || field.value.starts_with(b"application/grpc+"))
    })
}
