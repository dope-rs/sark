//! Queued connection output and its wire prefixes.

use std::{
    convert::Infallible,
    mem::{self, MaybeUninit},
};

use dope_quic::{
    conn::stream::resident::{Key, Tag},
    stream::send::Buffer,
    wire::{Mark, stream::Id, varint::VarInt},
};
use o3::buffer::{Residency, hold, segments, storage::inline};
use sark_core::http::payload::response::dispatch::chunk::Chunk;
use sark_core::manifold::stream::Boundary;

use crate::{conn::io::write::Stage, frame::Prefix, stream};

mod sealed;

pub(crate) use sealed::Sealed;

pub enum Content<'d> {
    Wire {
        prefix: Prefix,
        payload: Option<Prefix>,
    },
    Data {
        length: VarInt,
        payload: Option<Buffer<'d>>,
    },
}

impl From<&inline::Bytes> for Content<'_> {
    fn from(bytes: &inline::Bytes) -> Self {
        Self::Wire {
            prefix: Prefix::Inline(*bytes),
            payload: None,
        }
    }
}

pub struct Write<'d> {
    stream_id: Id,
    pub content: Content<'d>,
    state: Tag,
}

pub(in crate::conn) const fn data_head(length: VarInt) -> usize {
    1 + length.encoded_len() as usize
}

impl Content<'_> {
    pub(in crate::conn) fn charge(&self) -> WriteCharge {
        let (head, tail, _) = self.parts::<false>();
        head.join(tail)
    }

    pub(in crate::conn) fn parts<const SEND: bool>(&self) -> (WriteCharge, WriteCharge, usize) {
        match self {
            Self::Wire { prefix, payload } => {
                let tail = payload
                    .as_ref()
                    .map_or_else(WriteCharge::default, Stage::charge);
                (prefix.charge(), tail, usize::from(tail.wire_bytes != 0))
            }
            Self::Data { length, payload } => {
                let len = length.get() as usize;
                let (held, segments) = match payload {
                    Some(Buffer::Retained(data)) if SEND => {
                        let (resident, count, _) = data.measure::<true>();
                        (resident, count.get() as usize)
                    }
                    Some(bytes) => (bytes.resident(), usize::from(len != 0)),
                    None => (0, 0),
                };
                (
                    WriteCharge::new(data_head(*length), 0),
                    WriteCharge::new(len, held),
                    segments,
                )
            }
        }
    }

    pub(crate) fn retained(&self) -> hold::Charge {
        match self {
            Self::Wire { prefix, payload } => wire_retained(prefix, payload.as_ref()),
            Self::Data {
                payload: Some(payload),
                ..
            } => *payload.write_charge(&mut MaybeUninit::uninit()),
            Self::Data { payload: None, .. } => hold::Charge::default(),
        }
    }
}

fn wire_retained(prefix: &Prefix, payload: Option<&Prefix>) -> hold::Charge {
    let retained = |part: &Prefix| match part {
        Prefix::Inline(_) => hold::Charge::default(),
        Prefix::Owned(bytes) => hold::Charge::from_owner(bytes.len(), bytes.capacity()),
    };
    let head = retained(prefix);
    let tail = payload.map_or_else(hold::Charge::default, retained);
    hold::Charge::from_commit(
        head.logical + tail.logical,
        head.resident + tail.resident,
        head.owners + tail.owners,
    )
}

impl<'d> Write<'d> {
    pub(in crate::conn) fn new(
        target: stream::Identity,
        content: Content<'d>,
        boundary: Boundary,
    ) -> Self {
        let mark = match boundary {
            Boundary::More => Mark::Clear,
            Boundary::End => Mark::Set,
        };
        Self {
            stream_id: target.id,
            content,
            state: Tag::new(target.key, mark),
        }
    }

    pub(in crate::conn) fn single(
        target: stream::Identity,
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

    pub(crate) fn target(&self) -> (Id, Option<Key>) {
        (self.stream_id, self.state.key())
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
            Some(data) => Payload::measure(data),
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

impl Overflow {
    pub(in crate::conn) fn regular(self) -> crate::conn::Error {
        match self {
            Self::Wire { left, right } => crate::conn::Error::BatchRegularWire { left, right },
            Self::Resident { left, right } => {
                crate::conn::Error::BatchRegularResident { left, right }
            }
        }
    }
}

impl WriteCharge {
    pub(in crate::conn) const fn join(self, tail: Self) -> Self {
        Self::new(
            self.wire_bytes + tail.wire_bytes,
            self.resident_bytes + tail.resident_bytes,
        )
    }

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
