use dope_quic::wire::varint::VarInt;
use o3::mem;
use sark_core::manifold::stream::Boundary;

use crate::{conn::output, stream};

pub(in crate::conn) mod record;

pub(crate) struct Plan<T> {
    pub(super) length: VarInt,
    pub(super) payload: T,
    pub(super) charge: output::WriteCharge,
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

    pub(in crate::conn::io) fn into_write(
        self,
        target: stream::Target,
        boundary: Boundary,
    ) -> output::Write<'d> {
        output::Write::new(
            target,
            output::Content::Data {
                length: self.length,
                payload: self.payload.into_payload(),
            },
            boundary,
        )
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
