use crate::{
    body::{self, credit},
    route::Reject,
};
use o3::buffer::{hold, segments};

pub struct Codes<C> {
    pub message: C,
    pub internal: C,
    pub refused: C,
    pub calm: C,
    pub overflow: C,
}

impl<C: Copy> Codes<C> {
    pub const fn reject(&self, cause: Reject) -> C {
        match cause {
            Reject::BadRequest => self.message,
            Reject::Internal => self.internal,
            Reject::Unavailable => self.refused,
            Reject::PayloadTooLarge => self.calm,
        }
    }

    pub const fn body(&self, cause: &body::Error) -> C {
        match cause {
            body::Error::LengthMismatch { .. } | body::Error::InputFinished => self.message,
            body::Error::TooLarge { .. }
            | body::Error::Overflow { .. }
            | body::Error::Credit(
                credit::Error::ByteLimit { .. } | credit::Error::ChunkLimit { .. },
            ) => self.calm,
            body::Error::Credit(
                credit::Error::ByteOverflow { .. } | credit::Error::ChunkOverflow { .. },
            ) => self.overflow,
            body::Error::SegmentMismatch
            | body::Error::Credit(
                credit::Error::ByteUnderflow { .. } | credit::Error::ChunkUnderflow { .. },
            ) => self.internal,
        }
    }

    pub const fn segments(&self, cause: &segments::Error) -> C {
        match cause {
            segments::Error::SegmentCap(_)
            | segments::Error::ChainCap(_)
            | segments::Error::Retain(_) => self.calm,
            segments::Error::Count(_)
            | segments::Error::Logical(_)
            | segments::Error::Resident(_)
            | segments::Error::Boundary(_) => self.internal,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Full<A = usize> {
    pub used: usize,
    pub added: A,
    pub limit: usize,
}

impl Full<()> {
    pub const fn slots(limit: usize) -> Self {
        Self {
            used: limit,
            added: (),
            limit,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Overflow(hold::Overflow);

impl Overflow {
    pub const fn try_add(left: hold::Charge, right: hold::Charge) -> Result<hold::Charge, Self> {
        match left.try_add(right) {
            Ok(total) => Ok(total),
            Err(cause) => Err(Self(cause)),
        }
    }

    pub const fn cause(self) -> hold::Overflow {
        self.0
    }
}
