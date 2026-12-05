//! Queued connection output and its wire prefixes.

use std::{convert::Infallible, mem};

use dope_quic::{
    conn::stream::resident::Tag,
    stream::send::Buffer,
    wire::{Mark, stream::Id, varint::VarInt},
};
use o3::{
    buffer::{Residency, hold, segments},
    depot::capacity,
};
use sark_core::manifold::stream::Boundary;
use sark_http::payload::response::dispatch::chunk::Chunk;

use crate::{conn::io::write::Stage, frame::Prefix, stream};

mod sealed;

pub(crate) use sealed::Sealed;

pub enum Content<'d> {
    Wire {
        prefix: Prefix,
        payload: Option<Vec<u8>>,
    },
    Data {
        length: VarInt,
        payload: Option<Buffer<'d>>,
    },
}

pub struct Write<'d> {
    stream_id: Id,
    pub content: Content<'d>,
    state: Tag,
}

impl<'d, T: Stage<'d>> From<(stream::Target, T)> for Write<'d> {
    fn from((target, entry): (stream::Target, T)) -> Self {
        entry.into_write(target)
    }
}

impl Content<'_> {
    pub(in crate::conn) fn charge(&self) -> WriteCharge {
        match self {
            Self::Wire { prefix, payload } => {
                let prefix = prefix.charge();
                let (wire, resident) = match payload {
                    Some(bytes) => (bytes.len(), bytes.capacity()),
                    None => (0, 0),
                };
                WriteCharge::new(prefix.wire_bytes + wire, prefix.resident_bytes + resident)
            }
            Self::Data { length, payload } => WriteCharge::new(
                1 + usize::from(length.encoded_len()) + length.get() as usize,
                payload.as_ref().map_or(0, Buffer::resident),
            ),
        }
    }

    pub(in crate::conn) fn retained(&self) -> hold::Charge {
        match self {
            Self::Data { payload, .. } => match payload {
                Some(payload) => hold::Charge::from(payload),
                None => hold::Charge::default(),
            },
            Self::Wire { prefix, payload } => {
                let prefix = prefix.retention();
                let body = match payload {
                    Some(bytes) => hold::Charge::from_owner(bytes.len(), bytes.capacity()),
                    None => hold::Charge::default(),
                };
                hold::Charge {
                    logical_bytes: prefix.logical_bytes + body.logical_bytes,
                    resident_bytes: prefix.resident_bytes + body.resident_bytes,
                    owners: prefix.owners + body.owners,
                }
            }
        }
    }
}

impl<'d> Write<'d> {
    pub(in crate::conn) fn new(
        target: stream::Target,
        content: Content<'d>,
        boundary: Boundary,
    ) -> Self {
        let mark = match boundary {
            Boundary::More => Mark::Clear,
            Boundary::End => Mark::Set,
        };
        Self {
            stream_id: target.stream_id(),
            content,
            state: Tag::new(target.key(), mark),
        }
    }

    pub(in crate::conn) fn single(
        target: stream::Target,
        prefix: Prefix,
        boundary: Boundary,
    ) -> Self {
        Self::new(
            target,
            Content::Wire {
                prefix,
                payload: None,
            },
            boundary,
        )
    }

    pub(crate) fn target(&self) -> stream::Target {
        match self.state.key() {
            Some(key) => stream::Target::resident(self.stream_id, key),
            None => stream::Target::new(self.stream_id),
        }
    }

    pub const fn stream_id(&self) -> Id {
        self.stream_id
    }

    pub const fn boundary(&self) -> Boundary {
        match self.state.mark() {
            Mark::Clear => Boundary::More,
            Mark::Set => Boundary::End,
        }
    }

    pub(in crate::conn) fn charge(&self) -> WriteCharge {
        self.content.charge()
    }

    pub(crate) fn retained(&self) -> hold::Charge {
        self.content.retained()
    }

    pub(in crate::conn) fn demand(&self) -> (usize, usize, usize, capacity::Count) {
        match &self.content {
            Content::Wire { prefix, payload } => {
                let first = u32::from(!prefix.is_empty());
                let prefix = if first == 0 {
                    WriteCharge::default()
                } else {
                    prefix.charge()
                };
                let (wire, resident, second) = match payload {
                    Some(bytes) if !bytes.is_empty() => (bytes.len(), bytes.capacity(), 1),
                    _ => (0, 0, 0),
                };
                (
                    prefix.wire_bytes + wire,
                    prefix.resident_bytes + resident,
                    (first + second) as usize,
                    capacity::Count::new(first + second),
                )
            }
            Content::Data { length, payload } => {
                let (resident, segments, second) = match payload {
                    Some(payload) if length.get() != 0 => {
                        (payload.resident(), payload.segments(), 1)
                    }
                    Some(_) | None => (0, 0, 0),
                };
                (
                    1 + usize::from(length.encoded_len()) + length.get() as usize,
                    resident,
                    1 + segments,
                    capacity::Count::new(1 + second),
                )
            }
        }
    }
}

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

impl<'d> Payload<'d> for segments::raw::Data<'d, (), Infallible> {
    fn measure(&self) -> WriteCharge {
        WriteCharge::new(self.len().get(), self.resident())
    }

    fn into_payload(self) -> Option<Buffer<'d>> {
        Some(Buffer::from(self))
    }
}

impl<'d> Payload<'d> for &mut Option<segments::raw::Data<'d, (), Infallible>> {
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
