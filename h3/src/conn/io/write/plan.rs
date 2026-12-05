use dope_quic::{stream::send::Buffer, wire::varint::VarInt};
use o3::{
    buffer::{storage::inline, write::Sink},
    mem::{self, slot},
};
use sark_core::manifold::stream::Boundary;

use crate::{
    conn::{
        io::write::{self, budget},
        output,
    },
    frame::Prefix,
    stream,
};

pub(crate) struct Plan<T> {
    length: VarInt,
    payload: T,
    charge: output::WriteCharge,
}

impl<'d, T: output::Payload<'d>> Plan<T> {
    pub(in crate::conn::io) fn try_measured(
        length: VarInt,
        payload: T,
        charge: output::WriteCharge,
    ) -> Result<Self, mem::Rejected<T, output::Overflow>> {
        let prefix = output::WriteCharge::new(1 + usize::from(length.encoded_len()), 0);
        let charge = match prefix.try_add(charge) {
            Ok(charge) => charge,
            Err(error) => return Err(mem::Rejected::new(payload, error)),
        };
        Ok(Self {
            length,
            payload,
            charge,
        })
    }

    pub(super) fn into_content(self) -> output::Content<'d> {
        let payload = self.payload.into_payload();
        if let Some(Buffer::Inline(body)) = &payload {
            const { assert!(inline::CAPACITY < 64) }
            let mut frame = inline::Bytes::from([0, body.len() as u8]);
            if frame.write_slice(body.as_ref()).is_ok() {
                return output::Content::Wire {
                    prefix: Prefix::Inline(frame),
                    payload: None,
                };
            }
        }
        output::Content::Data {
            length: self.length,
            payload,
        }
    }
}

impl<T> Plan<T> {
    pub(in crate::conn::io) const fn charge(&self) -> output::WriteCharge {
        self.charge
    }

    pub(in crate::conn::io) fn into_payload(self) -> T {
        self.payload
    }
}

impl<'d, T: output::Payload<'d>> write::Stage<'d> for (Plan<T>, Boundary) {
    fn class(&self) -> budget::WriteClass {
        budget::WriteClass::Regular
    }

    fn charge(&self) -> output::WriteCharge {
        self.0.charge()
    }

    fn into_write(self, target: stream::Target) -> output::Write<'d> {
        output::Write::new(target, self.0.into_content(), self.1)
    }
}

impl<'d, T: output::Payload<'d>> write::Stage<'d> for (slot::Occupied<'_, Plan<T>>, Boundary) {
    fn class(&self) -> budget::WriteClass {
        budget::WriteClass::Regular
    }

    fn charge(&self) -> output::WriteCharge {
        self.0.charge()
    }

    fn into_write(self, target: stream::Target) -> output::Write<'d> {
        (self.0.into_inner(), self.1).into_write(target)
    }
}
