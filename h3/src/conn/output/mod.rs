//! Queued connection output and its wire prefixes.

use core::mem;

use dope_quic::stream::send::Buffer;
use o3::buffer::{
    Residency, hold, segments,
    write::{self, Reserved, consume},
};
use sark_http::{self, payload::response::dispatch::chunk::Chunk};

use crate::{conn, frame, qpack::encoder};

pub use crate::conn::io::write::plan::record::{Content, Write};

mod sealed;

pub(crate) use sealed::Sealed;

/// Immutable owners whose measured charges survive conversion into queued output.
pub trait Payload<'d>: Sealed + Sized {
    fn measure(&self) -> WriteCharge;
    fn into_payload(self) -> Option<Buffer<'d>>;
}

impl<'d> Payload<'d> for Buffer<'d> {
    fn measure(&self) -> WriteCharge {
        WriteCharge::new(self.len(), self.resident())
    }

    fn into_payload(self) -> Option<Buffer<'d>> {
        Some(self)
    }
}

impl<'d> Payload<'d> for Vec<u8> {
    fn measure(&self) -> WriteCharge {
        WriteCharge::new(self.len(), self.capacity())
    }

    fn into_payload(self) -> Option<Buffer<'d>> {
        Some(Buffer::Owned(self))
    }
}

impl<'d> Payload<'d> for Chunk<'d> {
    fn measure(&self) -> WriteCharge {
        WriteCharge::new(self.owner().len(), self.owner().resident())
    }

    fn into_payload(self) -> Option<Buffer<'d>> {
        Some(Buffer::Retained(self.into_owner().into()))
    }
}

impl<'d> Payload<'d> for segments::raw::Data<'d, (), core::convert::Infallible> {
    fn measure(&self) -> WriteCharge {
        WriteCharge::new(self.len().get(), self.resident())
    }

    fn into_payload(self) -> Option<Buffer<'d>> {
        Some(Buffer::from(self))
    }
}

impl<'d> Payload<'d> for &mut Option<segments::raw::Data<'d, (), core::convert::Infallible>> {
    fn measure(&self) -> WriteCharge {
        match self.as_ref() {
            Some(data) => data.measure(),
            None => WriteCharge::default(),
        }
    }

    fn into_payload(self) -> Option<Buffer<'d>> {
        self.take().map(Buffer::from)
    }
}

impl From<&encoder::Capacity<&mut encoder::State>> for frame::Prefix {
    fn from(capacity: &encoder::Capacity<&mut encoder::State>) -> Self {
        Self::Inline(capacity.pack())
    }
}

impl frame::Prefix {
    pub(in crate::conn) fn try_encode(
        wire: &impl frame::Wire,
        expected: usize,
    ) -> Result<Self, conn::Error> {
        let mut prefix = Self::new(expected);
        match &mut prefix {
            Self::Inline(bytes) => {
                let mut output = bytes.fit(expected);
                let mut writer = write::raw::Slice::new(output.as_mut());
                wire.encode(&mut writer)
                    .map_err(|error| conn::Error::prefix_write(expected, error))?;
                writer.try_complete().map_err(conn::Error::prefix_length)?;
                output.commit();
            }
            Self::Owned(bytes) => {
                let mut writer = Reserved::try_exact(bytes, expected)
                    .map_err(|error| conn::Error::Prefix {
                        required: expected,
                        error,
                    })?
                    .into_staged();
                wire.encode(&mut writer)
                    .map_err(|error| conn::Error::prefix_write(expected, error))?;
                writer
                    .try_complete()
                    .map_err(conn::Error::prefix_length)?
                    .commit();
            }
        }
        Ok(prefix)
    }

    pub(in crate::conn) fn new(expected: usize) -> Self {
        if expected <= conn::INLINE_PREFIX_CAPACITY {
            Self::Inline(o3::buffer::storage::inline::Bytes::new())
        } else {
            Self::Owned(Vec::new())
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

impl conn::Error {
    pub(in crate::conn) fn prefix_write(expected: usize, error: consume::Error) -> Self {
        let (additional, room) = error.into_parts();
        Self::PrefixWrite {
            expected,
            written: expected - room,
            additional: additional.get(),
        }
    }

    pub(in crate::conn) fn prefix_length(error: consume::Error) -> Self {
        let (expected, actual) = error.into_parts();
        Self::PrefixLength {
            expected: expected.get(),
            actual,
        }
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
