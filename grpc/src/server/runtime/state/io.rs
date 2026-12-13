use crate::{
    Code, encode, message,
    server::{
        config::Limits,
        runtime::state::{self, lanes},
    },
};
use o3::buffer::{
    resident, segments,
    storage::{self, NonEmpty, Shared},
    write,
};
use sark_h2::server::response;

pub(in crate::server) struct Io<'d> {
    pub(in crate::server) input_bytes: usize,
    pub(in crate::server) segments: segments::raw::Inbox<'d>,
    pub(in crate::server) output_messages: usize,
    pub(in crate::server) output_bytes: usize,
    pub(in crate::server) work: lanes::Schedule,
    pub(in crate::server) egress_released: bool,
}

impl<'d> Io<'d> {
    pub(super) fn try_new(limits: &Limits) -> Result<Self, state::Error> {
        let input = limits.input();
        Ok(Self {
            input_bytes: 0,
            segments: segments::raw::Inbox::try_new(segments::Plan {
                segments: input.segments(),
                chains: input.segments() / 2,
            })
            .map_err(state::Error::Storage)?,
            output_messages: 0,
            output_bytes: 0,
            work: lanes::Schedule::default(),
            egress_released: false,
        })
    }

    pub(super) fn can_pull(&self, limits: &Limits) -> bool {
        let output = limits.output();
        self.output_messages != output.messages()
            && self.output_bytes + message::HEADER_LEN <= output.wire_bytes()
    }

    pub(in crate::server) fn encode<
        const RETRY: bool,
        const CHECK_MESSAGES: bool,
        I: encode::Payload,
    >(
        &mut self,
        pending: &mut response::Pending<'_>,
        value: &I,
        limits: &Limits,
    ) -> Result<bool, Code> {
        let len = value.try_size()?;
        if len as usize > limits.bytes() {
            return Err(Code::ResourceExhausted);
        }
        let wire = len as usize + message::HEADER_LEN;
        let required = self.output_bytes + wire;
        let output = limits.output();
        if CHECK_MESSAGES && self.output_messages == output.messages()
            || required > output.wire_bytes()
        {
            return if RETRY && wire <= output.wire_bytes() {
                Ok(false)
            } else {
                Err(Code::ResourceExhausted)
            };
        }
        let header = message::Frame::header(message::Compression::Plain, len);
        if let Some(grant) = pending.try_inline(wire) {
            grant.frame(|out| encode::frame(value, out, header))?;
        } else {
            let owner = storage::Owned::try_with(wire).map_err(|_error| Code::ResourceExhausted)?;
            let mut owned =
                NonEmpty::try_from((owner, &header)).map_err(|_error| Code::Internal)?;
            encode::body(value, write::raw::Spare::from(&mut owned))?;
            let shared = NonEmpty::<Shared>::from(owned);
            let shared = NonEmpty::<Shared<resident::State<'_>>>::from(shared);
            *pending = response::Pending::from(segments::raw::Data::from(shared));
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
        pending: &mut response::Pending<'_>,
        released: &mut bool,
    ) {
        let left = pending.clear();
        if left != 0 {
            self.written(left, true, released);
        }
    }
}
