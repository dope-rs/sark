use crate::{
    body::{self, credit},
    route::Reject,
};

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
            body::Error::TooLarge { .. } | body::Error::Overflow { .. } => self.calm,
            body::Error::SegmentMismatch => self.internal,
            body::Error::Credit(error) => self.credit(error),
        }
    }

    pub const fn credit(&self, cause: &credit::Error) -> C {
        match cause {
            credit::Error::ByteLimit { .. } | credit::Error::ChunkLimit { .. } => self.calm,
            credit::Error::ByteOverflow { .. } | credit::Error::ChunkOverflow { .. } => {
                self.overflow
            }
            credit::Error::ByteUnderflow { .. } | credit::Error::ChunkUnderflow { .. } => {
                self.internal
            }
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
