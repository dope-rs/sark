use crate::{
    Code, encode, message,
    server::{call, config::Limits, input, runtime::state::lanes},
};
use dope::core::driver::schedule::clock;
use o3::{
    base::time::Positive,
    buffer::{
        self, resident, segments,
        storage::{self, NonEmpty, Shared},
        write,
    },
    depot::{self, capacity::Count, queue::pool},
    mem,
};
use sark_core::{
    deadline::{self, Book as _},
    manifold::stream::Boundary,
};
use sark_h2::{conn::event, server::response, stream::Key};
use std::{mem::MaybeUninit, num::NonZero};

pub struct Io<'d> {
    pub(in crate::server) input: input::Store<'d>,
    pub(in crate::server) segments:
        mem::raw::Owner<segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>>,
    pub(in crate::server) output_messages: usize,
    pub(in crate::server) output_bytes: usize,
    pub(in crate::server) work: lanes::Schedule,
    pub(in crate::server) egress_released: bool,
    pub(in crate::server) capacity: Count,
    pub(in crate::server) call_deadlines: Option<deadline::Exact<Key, clock::Deadline<'d>>>,
}

impl<'d> Io<'d> {
    pub fn cancel(&mut self, key: Key) {
        if let Some(book) = &mut self.call_deadlines {
            book.cancel(key);
        }
    }

    pub(in crate::server::runtime::state) fn try_deadline(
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
                let book = match deadline::Exact::try_new(self.capacity) {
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

    /// # Safety
    /// The row and index belong to this IO root, after any prepared header rollback.
    pub(in crate::server) unsafe fn clear_row<R, P: Iterator, T>(
        &mut self,
        index: usize,
        row: &mut call::raw::State<'d, R, P, Code, T>,
        released: &mut bool,
    ) {
        match row {
            call::raw::State::Input { input, .. } => unsafe {
                self.release(index, input);
                self.clear_frames(index);
            },
            call::raw::State::Unary { pending, .. } | call::raw::State::Stream { pending, .. } => unsafe {
                self.clear_output(pending, released);
            },
            call::raw::State::Status { .. } => {}
        }
    }

    /// # Safety
    /// Index and input belong to this original root's selected live row.
    pub unsafe fn stage<T>(
        &mut self,
        index: usize,
        input: &mut input::Input<'d, T>,
        chunk: event::raw::DataPayload<'d>,
        boundary: Boundary,
        local: usize,
        total: usize,
    ) -> Result<bool, Code> {
        if chunk.is_empty() {
            drop(chunk);
            if matches!(input.boundary, Boundary::End) {
                return Err(Code::Internal);
            }
            input.boundary = boundary;
            let pending = matches!(boundary, Boundary::End)
                || !unsafe { depot::raw::Project::project(&self.input.data, index) }.is_empty();
            return Ok(pending);
        }
        if matches!(input.boundary, Boundary::End) {
            return Err(Code::Internal);
        }
        let added = chunk.len();
        let charge = input.charge.checked_add(added).ok_or(Code::Internal)?;
        let used = self.input.used.checked_add(added).ok_or(Code::Internal)?;
        if charge > local || used > total {
            return Err(Code::ResourceExhausted);
        }
        let mut lane = unsafe { depot::raw::Project::project(&mut self.input.data, index) };
        let vacant = lane.vacant().ok_or(Code::ResourceExhausted)?;
        vacant.append(chunk);
        input.boundary = boundary;
        input.charge = charge;
        self.input.used = used;
        Ok(true)
    }

    /// # Safety
    /// Index and input belong to this original selected row.
    pub unsafe fn step<T>(
        &mut self,
        index: usize,
        input: &mut input::Input<'d, T>,
        limit: usize,
    ) -> Result<input::Turn, Code> {
        let mut lane = unsafe { depot::raw::Project::project(&mut self.input.data, index) };
        let next = match lane.front_mut() {
            Some(mut front) => {
                let chunk = front.get_mut();
                let next = input.deframer.next(chunk, self.segments.get());
                if chunk.is_empty() {
                    front.pop();
                }
                next
            }
            None => Ok(None),
        };
        let next = match next {
            Ok(next) => next,
            Err(error) => return Err(error.code()),
        };
        if let Some(frame) = next {
            let frame = match frame.into_plain() {
                Ok(frame) => frame,
                Err(_) => return Err(Code::Internal),
            };
            let mut messages =
                unsafe { depot::raw::Project::project(&mut self.input.messages, index) };
            let count = NonZero::<usize>::MIN.saturating_add(messages.count().get());
            if count.get() > limit {
                return Err(Code::ResourceExhausted);
            }
            let vacant = messages.vacant().ok_or(Code::ResourceExhausted)?;
            vacant.append(frame);
            return Ok(
                if !lane.is_empty() || matches!(input.boundary, Boundary::End) {
                    input::Turn::Pending
                } else {
                    input::Turn::Idle
                },
            );
        }
        if !lane.is_empty() {
            return Ok(input::Turn::Pending);
        }
        match input.boundary {
            Boundary::More => Ok(input::Turn::Idle),
            Boundary::End if input.deframer.is_idle() => Ok(input::Turn::Complete),
            Boundary::End => Err(Code::Internal),
        }
    }

    /// # Safety
    /// Index and charge belong to this original input ledger.
    pub unsafe fn release<T>(&mut self, index: usize, input: &mut input::Input<'d, T>) {
        unsafe { depot::raw::Project::project(&mut self.input.data, index) }.clear();
        self.input.used -= input.charge;
        input.charge = 0;
    }

    /// # Safety
    /// Index is this root's selected completed input row.
    pub(in crate::server) unsafe fn one(
        &mut self,
        index: usize,
    ) -> Result<pool::Front<'_, message::Frame<'d>, ()>, Code> {
        let lane = unsafe { depot::raw::Project::project(&mut self.input.messages, index) };
        if lane.count().get() != 1 {
            return Err(Code::InvalidArgument);
        }
        let (front, ()) = unsafe { depot::raw::Project::<(), pool::Head>::project((lane, ()), ()) };
        Ok(front)
    }

    /// # Safety
    /// Index belongs to this root's selected live input row.
    pub unsafe fn clear_frames(&mut self, index: usize) {
        unsafe { depot::raw::Project::project(&mut self.input.messages, index) }.clear();
    }

    pub fn can_pull(&self, limits: &Limits) -> Result<bool, Code> {
        let output = limits.output();
        if self.output_messages == output.messages() {
            return Ok(false);
        }
        let required = self
            .output_bytes
            .checked_add(message::HEADER_LEN)
            .ok_or(Code::Internal)?;
        Ok(required <= output.wire_bytes())
    }

    /// # Safety
    /// Pending is this root's original Empty field. Without CHECK_MESSAGES,
    /// this same exclusive owner just passed can_pull.
    pub unsafe fn encode<
        const RETRY: bool,
        const CHECK_MESSAGES: bool,
        I: buffer::raw::Initializer,
    >(
        &mut self,
        pending: &mut response::raw::Pending<'_>,
        value: I,
        limits: &Limits,
    ) -> Result<bool, Code> {
        let len = match encode::length(value.len()) {
            Ok(len) => len,
            Err(_) => return Err(Code::ResourceExhausted),
        };
        if len as usize > limits.bytes() {
            return Err(Code::ResourceExhausted);
        }
        let wire = len as usize + message::HEADER_LEN;
        let output = limits.output();
        if wire > output.wire_bytes() {
            return Err(Code::ResourceExhausted);
        }
        if CHECK_MESSAGES && self.output_messages == output.messages() {
            return if RETRY {
                Ok(false)
            } else {
                Err(Code::ResourceExhausted)
            };
        }
        let required = self.output_bytes.checked_add(wire).ok_or(Code::Internal)?;
        if required > output.wire_bytes() {
            return if RETRY {
                Ok(false)
            } else {
                Err(Code::ResourceExhausted)
            };
        }
        let written = match unsafe { encode(pending, value, len) } {
            Ok(written) => written,
            Err(_) => return Err(Code::ResourceExhausted),
        };
        self.output_messages += 1;
        self.output_bytes += written;
        Ok(true)
    }

    /// # Safety
    /// Amount is this same final message's actual native publication; complete
    /// is the Empty tag of its already-consumed original Pending.
    pub unsafe fn written(&mut self, amount: usize, complete: bool, released: &mut bool) {
        self.output_bytes -= amount;
        if complete {
            self.output_messages -= 1;
        }
        *released = true;
    }

    /// # Safety
    /// The original row's prepared header was discarded, and this Pending is
    /// this root's sole still-charged message. No native-owned prefix remains here.
    pub unsafe fn clear_output(
        &mut self,
        pending: &mut response::raw::Pending<'_>,
        released: &mut bool,
    ) {
        let left = pending.len();
        if left != 0 {
            self.output_bytes -= left;
            self.output_messages -= 1;
            *released = true;
        }
        *pending = response::raw::Pending::Empty;
    }
}

/// # Safety
/// The final field is Empty and exclusive; value fits limit before publication or credit.
unsafe fn encode<I: buffer::raw::Initializer>(
    pending: &mut response::raw::Pending<'_>,
    value: I,
    limit: u32,
) -> Result<usize, storage::AllocError> {
    'inline: {
        let bytes = unsafe { pending.spare() };
        let mut target = match write::Prefix::<_, { message::HEADER_LEN }>::try_new(bytes, limit) {
            Ok(target) => target,
            Err(_) => break 'inline,
        };
        let header = unsafe { write(value, target.body().spare_parts()) };
        let written = target.prepend(header).len().get();
        unsafe { pending.commit(written) };
        return Ok(written);
    }
    let mut target = write::Prefix::<storage::Owned, { message::HEADER_LEN }>::try_with(limit)?;
    let header = unsafe { write(value, target.body().spare_parts()) };
    let shared = storage::NonEmpty::<storage::Shared>::from(target.prepend(header));
    let written = shared.len().get();
    let shared = storage::NonEmpty::<storage::Shared<resident::State<'_>>>::from(shared);
    *pending = response::raw::Pending::Retained(segments::raw::Data::from(shared));
    Ok(written)
}

/// # Safety
/// Count and payload are disjoint parts of the admitted writer; count is zero and bound fits u32.
unsafe fn write<I: buffer::raw::Initializer, L: buffer::raw::Length>(
    value: I,
    (count, payload): (&mut L, &mut [MaybeUninit<u8>]),
) -> [u8; message::HEADER_LEN] {
    let len = payload.len();
    unsafe { value.initialize(payload) };
    *count = L::from_usize(len);
    message::Frame::header(message::Compression::Plain, (*count).into_usize() as u32)
}
