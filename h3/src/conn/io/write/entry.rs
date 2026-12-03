use o3::{buffer::hold, depot::queue::ring, mem::slot};
use sark_core::manifold::stream::Boundary;

use crate::{
    conn::{
        io::write::{budget, plan},
        output,
    },
    frame, stream,
};

pub(in crate::conn) struct Entry<'d> {
    class: budget::WriteClass,
    boundary: Boundary,
    content: output::Content<'d>,
    charge: output::WriteCharge,
}

pub(crate) trait Stage<'d>: Sized {
    fn class(&self) -> budget::WriteClass;
    fn charge(&self) -> output::WriteCharge;
    fn into_write(self, target: stream::Target) -> output::Write<'d>;
}

impl<'d> Entry<'d> {
    pub(in crate::conn) fn single(
        class: budget::WriteClass,
        prefix: frame::Prefix,
        boundary: Boundary,
    ) -> Self {
        Self {
            class,
            boundary,
            charge: prefix.charge(),
            content: output::Content::Wire {
                prefix,
                payload: None,
            },
        }
    }

    pub(in crate::conn) fn frame(
        class: budget::WriteClass,
        prefix: frame::Prefix,
        payload: Vec<u8>,
        boundary: Boundary,
    ) -> Self {
        let content = output::Content::Wire {
            prefix,
            payload: Some(payload),
        };
        Self {
            class,
            boundary,
            charge: content.charge(),
            content,
        }
    }

    pub(in crate::conn::io) fn planned<T: output::Payload<'d>>(
        class: budget::WriteClass,
        plan: plan::Plan<T>,
        boundary: Boundary,
    ) -> Self {
        Self {
            class,
            boundary,
            charge: plan.charge,
            content: output::Content::Data {
                length: plan.length,
                payload: plan.payload.into_payload(),
            },
        }
    }

    pub(in crate::conn) fn finish(&mut self) {
        self.boundary = Boundary::End;
    }

    pub(in crate::conn) fn retained(&self) -> hold::Charge {
        self.content.retained()
    }
}

impl<'d> Stage<'d> for Entry<'d> {
    fn class(&self) -> budget::WriteClass {
        self.class
    }

    fn charge(&self) -> output::WriteCharge {
        self.charge
    }

    fn into_write(self, target: stream::Target) -> output::Write<'d> {
        output::Write::new(target, self.content, self.boundary)
    }
}

impl<'d> Stage<'d> for slot::Occupied<'_, Entry<'d>> {
    fn class(&self) -> budget::WriteClass {
        self.class
    }

    fn charge(&self) -> output::WriteCharge {
        self.charge
    }

    fn into_write(self, target: stream::Target) -> output::Write<'d> {
        self.into_inner().into_write(target)
    }
}

impl<'d> Stage<'d> for frame::Prefix {
    fn class(&self) -> budget::WriteClass {
        budget::WriteClass::Critical
    }

    fn charge(&self) -> output::WriteCharge {
        let resident = match self {
            Self::Inline(_) => 0,
            Self::Owned(bytes) => bytes.capacity(),
        };
        output::WriteCharge::new(self.len(), resident)
    }

    fn into_write(self, target: stream::Target) -> output::Write<'d> {
        output::Write::single(target, self, Boundary::More)
    }
}

impl<'d> Stage<'d> for ring::Front<'_, ring::Fifo<(frame::Prefix, u64)>> {
    fn class(&self) -> budget::WriteClass {
        budget::WriteClass::Critical
    }

    fn charge(&self) -> output::WriteCharge {
        self.get().0.charge()
    }

    fn into_write(self, target: stream::Target) -> output::Write<'d> {
        output::Write::single(target, self.remove().0, Boundary::More)
    }
}
