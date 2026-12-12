use std::mem::MaybeUninit;

use dope_quic::stream::send::Buffer;
use dope_quic::wire::varint::VarInt;
use o3::{
    alloc::{self, VecExt as _},
    buffer::{hold, write::Sink},
};
use sark_h3::{
    conn::{output, output::Content},
    frame::{
        Header,
        Prefix::{Inline, Owned},
        TYPE_DATA,
    },
};

pub trait Prefix {
    fn try_prefix(self, length: VarInt) -> Result<Vec<u8>, alloc::Error>;
}

impl Prefix for VarInt {
    fn try_prefix(self, length: VarInt) -> Result<Vec<u8>, alloc::Error> {
        let mut wire = Vec::new();
        wire.write_slices([self.pack().as_ref(), length.pack().as_ref()])?;
        Ok(wire)
    }
}

pub trait Write {
    fn try_bytes(self) -> Result<Vec<u8>, alloc::Error>;
    fn charge(&self) -> Option<hold::Charge>;
}
impl Write for output::Write<'_> {
    fn try_bytes(self) -> Result<Vec<u8>, alloc::Error> {
        let mut bytes = Vec::new();
        let (length, payload) = match self.content {
            Content::Wire { prefix, payload } => {
                let body = payload.as_deref().unwrap_or_default();
                match prefix {
                    Inline(prefix) => bytes.write_slices([prefix.as_ref(), body])?,
                    Owned(prefix) => {
                        bytes = prefix;
                        bytes.write_slice(body)?;
                    }
                }
                return Ok(bytes);
            }
            Content::Data { length, payload } => (length, payload),
        };
        let header = Header {
            kind: TYPE_DATA,
            length,
            header_len: usize::from(TYPE_DATA.encoded_len()) + usize::from(length.encoded_len()),
        };
        let size = header
            .header_len
            .checked_add(payload.as_ref().map_or(0, Buffer::len))
            .ok_or(alloc::Error::Overflow)?;
        bytes = Vec::try_new(size)?;
        header.encode(&mut bytes)?;
        if let Some(payload) = payload {
            match payload {
                Buffer::Inline(payload) => bytes.write_slice(payload.as_ref())?,
                Buffer::Owned(payload) => bytes.write_slice(&payload)?,
                Buffer::Copied(payload) => bytes.write_slice(payload.as_slice())?,
                Buffer::Allocated(payload) => bytes.write_slice(payload.as_ref())?,
                Buffer::Complete(payload) => bytes.write_slice(payload.as_ref())?,
                Buffer::Retained(payload) => {
                    for segment in &payload {
                        bytes.write_slice(segment)?;
                    }
                }
            }
        }
        Ok(bytes)
    }
    fn charge(&self) -> Option<hold::Charge> {
        let owned = |bytes: &Vec<u8>| hold::Charge {
            logical_bytes: bytes.len(),
            resident_bytes: bytes.capacity(),
            owners: usize::from(!bytes.is_empty() && bytes.capacity() != 0),
        };
        let (prefix, payload) = match &self.content {
            Content::Wire { prefix, payload } => (
                match prefix {
                    Inline(_) => hold::Charge::default(),
                    Owned(bytes) => owned(bytes),
                },
                payload.as_ref(),
            ),
            Content::Data {
                payload: Some(Buffer::Retained(_)),
                ..
            } => return None,
            Content::Data { payload, .. } => {
                return Some(match payload {
                    Some(payload) => *payload.write_charge(&mut MaybeUninit::uninit()),
                    None => hold::Charge::default(),
                });
            }
        };
        let body = payload.map_or(hold::Charge::default(), owned);
        Some(hold::Charge {
            logical_bytes: prefix.logical_bytes + body.logical_bytes,
            resident_bytes: prefix.resident_bytes + body.resident_bytes,
            owners: prefix.owners + body.owners,
        })
    }
}
