use crate::{
    Code, encode, message,
    server::{config::Limits, input, runtime::state::lanes},
};
use dope::core::driver::schedule::clock;
use o3::{
    base::time::Positive,
    buffer::{
        self, resident, segments,
        storage::{self, NonEmpty, Shared},
    },
    depot::capacity::Count,
};
use sark_core::deadline::{self, Book as _};
use sark_h2::{server::response, stream::Key};

pub struct Io<'d> {
    pub(in crate::server) input: input::Store<'d>,
    pub(in crate::server) segments: segments::raw::Inbox<'d>,
    pub(in crate::server) output_messages: usize,
    pub(in crate::server) output_bytes: usize,
    pub(in crate::server) work: lanes::Schedule,
    pub(in crate::server) egress_released: bool,
    pub(in crate::server) capacity: Count,
    pub(in crate::server) call_deadlines: Option<deadline::Exact<Key, clock::Deadline<'d>>>,
}

impl<'d> Io<'d> {
    pub(super) fn cancel(&mut self, key: Key) {
        if let Some(book) = &mut self.call_deadlines {
            book.cancel(key);
        }
    }

    pub(super) fn try_deadline(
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

    pub(super) fn can_pull(&self, limits: &Limits) -> Result<bool, Code> {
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
    pub(in crate::server) unsafe fn encode<
        const RETRY: bool,
        const CHECK_MESSAGES: bool,
        I: encode::raw::Payload,
    >(
        &mut self,
        pending: &mut response::raw::Pending<'_>,
        value: I,
        limits: &Limits,
    ) -> Result<bool, Code> {
        let Ok(len) = u32::try_from(value.size()) else {
            return Err(Code::ResourceExhausted);
        };
        if len as usize > limits.bytes() {
            return Err(Code::ResourceExhausted);
        }
        let wire = (len as usize)
            .checked_add(message::HEADER_LEN)
            .ok_or(Code::ResourceExhausted)?;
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
        // SAFETY: this call owns the original empty response slot.
        let inline = unsafe { pending.spare() };
        if wire <= inline.len() {
            // SAFETY: the header and exact body fit the slot; both are written before publication.
            unsafe {
                encode::raw::frame(value, inline.as_mut_ptr(), len)?;
                pending.commit(wire);
            }
        } else {
            let Ok(mut owner) = storage::Owned::try_with(wire) else {
                return Err(Code::ResourceExhausted);
            };
            // SAFETY: this fresh allocation has exactly wire bytes. Its header makes the
            // initialized allocation nonempty even when the message body has zero bytes.
            let owned = unsafe {
                encode::raw::frame(value, owner.as_mut_ptr().cast(), len)?;
                buffer::raw::Target::set_len(&mut owner, wire);
                buffer::raw::Source::nonempty(owner)
            };
            let shared = NonEmpty::<Shared>::from(owned);
            let shared = NonEmpty::<Shared<resident::State<'_>>>::from(shared);
            *pending = response::raw::Pending::Retained(segments::raw::Data::from(shared));
        }
        self.output_messages += 1;
        self.output_bytes = required;
        Ok(true)
    }

    pub(super) fn written(&mut self, amount: usize, complete: bool, released: &mut bool) {
        self.output_bytes -= amount;
        if complete {
            self.output_messages -= 1;
        }
        *released = true;
    }

    pub(super) fn clear_output(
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
