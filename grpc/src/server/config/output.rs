use std::num::NonZero;

use sark_core::manifold::lane::limits::Bound;

use crate::{message, server::config::error::Field};

const DEFAULT_WIRE_BYTES: usize = 64 << 20;

/// Valid pending-output limits for one gRPC connection.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Output {
    pub(in crate::server) messages: NonZero<u32>,
    wire_bytes: usize,
}

impl Output {
    pub(super) const DEFAULT: Self = Self {
        messages: NonZero::<u32>::MIN.saturating_add(8191),
        wire_bytes: DEFAULT_WIRE_BYTES,
    };

    pub fn try_new(messages: usize, bytes: usize) -> Result<Self, Bound<Field>> {
        let messages = Bound::try_positive(Field::OutputMessages, messages)?;
        Bound::try_minimum(Field::OutputWireBytes, bytes, message::HEADER_LEN)?;
        let messages = Bound::try_narrow(Field::OutputMessages, messages)?;
        Ok(Self {
            messages,
            wire_bytes: bytes,
        })
    }

    pub const fn messages(&self) -> usize {
        self.messages.get() as usize
    }

    pub const fn wire_bytes(&self) -> usize {
        self.wire_bytes
    }
}

impl Default for Output {
    fn default() -> Self {
        Self::DEFAULT
    }
}

const _: () = assert!(!core::mem::needs_drop::<Output>());
