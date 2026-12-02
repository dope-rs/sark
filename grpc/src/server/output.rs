use sark_http::field;

#[repr(u8)]
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Phase<P = ()> {
    Head = 0,
    Body = 1,
    Partial(P) = 2,
}

const _: () = assert!(
    std::mem::size_of::<Phase>() == std::mem::size_of::<Phase<std::convert::Infallible>>()
        && std::mem::align_of::<Phase>() == std::mem::align_of::<Phase<std::convert::Infallible>>()
);

pub(in crate::server) const HEADERS: [field::Entry<'static>; 2] = [
    field::Entry::pseudo(
        field::Pseudo::Status,
        field::literal!(field::Value::try_bytes(b"200")),
    ),
    field::Entry::new(
        field::literal!(field::Lower::try_bytes(b"content-type")),
        field::literal!(field::Value::try_bytes(b"application/grpc+proto")),
    ),
];

use crate::server::{config::Limits, runtime::state::Io};
use crate::{Code, message};

impl Io<'_> {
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
}

pub(in crate::server) mod raw {
    use super::*;
    use o3::buffer::{
        raw::{Initializer, Length},
        resident, segments, storage,
        write,
    };
    use sark_h2::server::response::{Pending, raw};

    use crate::message;

    /// # Safety
    /// The original final field is Empty and exclusively held. The unchanged
    /// message fits body_limit; publication and credit have not occurred.
    pub(in crate::server) unsafe fn encode<I: Initializer>(
        pending: &mut Pending<'_>,
        value: I,
        body_limit: u32,
    ) -> Result<usize, storage::AllocError> {
        'inline: {
            // SAFETY: this is the original Empty field under its exclusive loan.
            let bytes = unsafe { raw::inline_bytes(pending) };
            let mut target =
                match write::Prefix::<_, { message::HEADER_LEN }>::try_new(bytes, body_limit) {
                    Ok(target) => target,
                    Err(_) => break 'inline,
                };
            // SAFETY: the admitted body and its original staged count stay together.
            let header = unsafe { write(value, target.body().spare_parts()) };
            let written = target.prepend(header).len().get();
            // SAFETY: the byte loan ended after the same writer initialized its prefix.
            unsafe { raw::commit_inline(pending, written) };
            return Ok(written);
        }
        let mut target =
            write::Prefix::<storage::Owned, { message::HEADER_LEN }>::try_with(body_limit)?;
        // SAFETY: the admitted body retains its original staged count and final owner.
        let header = unsafe { write(value, target.body().spare_parts()) };
        let shared = storage::NonEmpty::<storage::Shared>::from(target.prepend(header));
        let written = shared.len().get();
        let shared = storage::NonEmpty::<storage::Shared<resident::State<'_>>>::from(shared);
        *pending = Pending::Retained(segments::raw::Data::from(shared));
        Ok(written)
    }

    /// # Safety
    /// Count and payload are disjoint parts of the same admitted body writer.
    /// Its count starts at zero and its payload bound fits u32.
    unsafe fn write<I: Initializer, L: Length>(
        value: I,
        (count, payload): (&mut L, &mut [std::mem::MaybeUninit<u8>]),
    ) -> [u8; message::HEADER_LEN] {
        let len = payload.len();
        // SAFETY: this exact suffix has the same source's previously admitted length.
        unsafe { value.initialize(payload) };
        *count = L::from_usize(len);
        message::Frame::header(message::Compression::Plain, (*count).into_usize() as u32)
    }

    impl Io<'_> {
        /// # Safety
        /// Pending is this root's original Empty field. Without CHECK_MESSAGES,
        /// this same exclusive owner just passed can_pull.
        pub unsafe fn encode<const RETRY: bool, const CHECK_MESSAGES: bool, I: Initializer>(
            &mut self,
            pending: &mut Pending<'_>,
            value: I,
            limits: &Limits,
        ) -> Result<bool, Code> {
            let len = match crate::encode::length(value.len()) {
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
            // SAFETY: the same final field retains the empty and logical admission.
            let written = match unsafe { crate::server::output::raw::encode(pending, value, len) } {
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
        pub unsafe fn clear_output(&mut self, pending: &mut Pending<'_>, released: &mut bool) {
            let remaining = pending.len();
            if remaining != 0 {
                self.output_bytes -= remaining;
                self.output_messages -= 1;
                *released = true;
            }
            *pending = Pending::Empty;
        }
    }
}
