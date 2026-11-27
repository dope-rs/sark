//! Queued connection output and its wire prefixes.

use core::{mem, ops};

use o3::buffer::{Residency, hold, resident, segments, storage, storage::inline, write::Reserved};
use sark_http::{self, payload::response::dispatch::chunk::Chunk};

use crate::{conn, frame, frame::Writer, qpack::encoder};

pub use crate::conn::io::write::plan::record::{Content, Write};

mod sealed;

pub(crate) use sealed::Sealed;

pub enum WritePayload<'d> {
    Owned(Vec<u8>),
    Retained(segments::Source<'d>),
}

impl WritePayload<'_> {
    pub fn len(&self) -> usize {
        match self {
            Self::Owned(bytes) => bytes.len(),
            Self::Retained(bytes) => bytes.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(in crate::conn) fn resident_len(&self) -> usize {
        match self {
            Self::Owned(bytes) => bytes.capacity(),
            Self::Retained(bytes) => bytes.resident(),
        }
    }

    pub(in crate::conn) fn retention(&self) -> hold::Charge {
        match self {
            Self::Owned(bytes) => hold::Charge::from_owner(bytes.len(), bytes.capacity()),
            Self::Retained(bytes) => hold::Charge::from(bytes),
        }
    }
}

/// Immutable owners whose measured charges survive conversion into queued output.
pub trait Payload<'d>: Sealed + Sized {
    fn measure(&self) -> WriteCharge;
    fn into_payload(self) -> WritePayload<'d>;
}

impl<'d> Payload<'d> for WritePayload<'d> {
    fn measure(&self) -> WriteCharge {
        WriteCharge::new(self.len(), self.resident_len())
    }

    fn into_payload(self) -> WritePayload<'d> {
        self
    }
}

impl<'d> Payload<'d> for Vec<u8> {
    fn measure(&self) -> WriteCharge {
        WriteCharge::new(self.len(), self.capacity())
    }

    fn into_payload(self) -> WritePayload<'d> {
        WritePayload::Owned(self)
    }
}

impl<'d> Payload<'d> for Chunk<'d> {
    fn measure(&self) -> WriteCharge {
        WriteCharge::new(self.owner().len(), self.owner().resident())
    }

    fn into_payload(self) -> WritePayload<'d> {
        WritePayload::Retained(self.into_owner().into())
    }
}

impl<'d> Payload<'d> for segments::Source<'d> {
    fn measure(&self) -> WriteCharge {
        WriteCharge::new(self.len(), self.resident())
    }

    fn into_payload(self) -> WritePayload<'d> {
        WritePayload::from(self)
    }
}

impl<'d> From<segments::Source<'d>> for WritePayload<'d> {
    fn from(body: segments::Source<'d>) -> Self {
        Self::Retained(body)
    }
}

impl<'d> From<storage::Shared> for WritePayload<'d> {
    fn from(body: storage::Shared) -> Self {
        Self::Retained(resident::Shared::from(body).into())
    }
}

impl<'d> From<resident::Shared<'d>> for WritePayload<'d> {
    fn from(body: resident::Shared<'d>) -> Self {
        Self::Retained(body.into())
    }
}

#[derive(PartialEq, Eq)]
pub enum WritePrefix {
    Inline(inline::Bytes),
    Owned(Vec<u8>),
}

impl From<&encoder::Capacity<&mut encoder::State>> for WritePrefix {
    fn from(capacity: &encoder::Capacity<&mut encoder::State>) -> Self {
        Self::Inline(capacity.pack())
    }
}

impl WritePrefix {
    pub(in crate::conn) fn try_encode(wire: &impl frame::Wire) -> Result<Self, conn::Error> {
        let expected = wire.encoded_len();
        let mut prefix = Self::new(expected);
        let mut writer = prefix.writer(expected)?;
        if let Err(error) = wire.encode(&mut writer) {
            match error {}
        }
        writer.finish()?;
        Ok(prefix)
    }

    pub(in crate::conn) fn new(expected: usize) -> Self {
        if expected <= conn::INLINE_PREFIX_CAPACITY {
            Self::Inline(inline::Bytes::new())
        } else {
            Self::Owned(Vec::new())
        }
    }

    pub(in crate::conn) fn writer(&mut self, expected: usize) -> Result<Writer<'_>, conn::Error> {
        match self {
            Self::Inline(bytes) => Ok(Writer::inline(bytes.fit(expected))),
            Self::Owned(bytes) => Ok(Writer::owned(
                Reserved::try_exact(bytes, expected)
                    .map_err(|error| conn::Error::Prefix {
                        required: expected,
                        error,
                    })?
                    .into_staged(),
            )),
        }
    }

    fn resident_len(&self) -> usize {
        match self {
            Self::Inline(_) => 0,
            Self::Owned(bytes) => bytes.capacity(),
        }
    }

    pub(crate) fn charge(&self) -> WriteCharge {
        WriteCharge::new(self.len(), self.resident_len())
    }

    pub(in crate::conn) fn retention(&self) -> hold::Charge {
        match self {
            Self::Inline(_) => hold::Charge::default(),
            Self::Owned(bytes) => hold::Charge::from_owner(bytes.len(), bytes.capacity()),
        }
    }
}

impl From<frame::WriteError> for conn::Error {
    fn from(error: frame::WriteError) -> Self {
        match error {
            frame::WriteError::Write {
                expected,
                written,
                additional,
            } => Self::PrefixWrite {
                expected,
                written,
                additional,
            },
            frame::WriteError::Length { expected, actual } => {
                Self::PrefixLength { expected, actual }
            }
        }
    }
}

impl ops::Deref for WritePrefix {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Inline(prefix) => prefix.as_ref(),
            Self::Owned(bytes) => bytes,
        }
    }
}

impl From<Vec<u8>> for WritePrefix {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Owned(bytes)
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct WriteCharge {
    pub(crate) wire_bytes: usize,
    pub(crate) resident_bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Overflow {
    Wire { left: usize, right: usize },
    Resident { left: usize, right: usize },
}

impl WriteCharge {
    pub(crate) const fn new(wire: usize, stored: usize) -> Self {
        Self {
            wire_bytes: wire,
            resident_bytes: stored,
        }
    }

    pub(crate) fn try_add(self, right: Self) -> Result<Self, Overflow> {
        let wire = self
            .wire_bytes
            .checked_add(right.wire_bytes)
            .ok_or(Overflow::Wire {
                left: self.wire_bytes,
                right: right.wire_bytes,
            })?;
        let resident = self
            .resident_bytes
            .checked_add(right.resident_bytes)
            .ok_or(Overflow::Resident {
                left: self.resident_bytes,
                right: right.resident_bytes,
            })?;
        Ok(Self::new(wire, resident))
    }
}

const _: () = assert!(mem::size_of::<Write<'_>>() <= 10 * mem::size_of::<u64>());
