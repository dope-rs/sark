use dope_quic::stream::send::Buffer;
use dope_quic::wire::varint::VarInt;
use o3::{alloc, buffer::hold};
use sark_h3::{
    conn::{output, output::Content},
    frame::TYPE_DATA,
};

pub trait Prefix {
    fn try_prefix(self, length: VarInt) -> Result<Vec<u8>, alloc::Error>;
}

impl Prefix for VarInt {
    fn try_prefix(self, length: VarInt) -> Result<Vec<u8>, alloc::Error> {
        let mut wire = Vec::new();
        self.encode(&mut wire)?;
        length.encode(&mut wire)?;
        Ok(wire)
    }
}

pub trait Write {
    fn into_bytes(self) -> Vec<u8>;
    fn charge(&self) -> Option<hold::Charge>;
}
impl Write for output::Write<'_> {
    fn into_bytes(self) -> Vec<u8> {
        let (mut bytes, payload) = match self.content {
            Content::Wire { prefix, payload } => (
                match prefix {
                    sark_h3::frame::Prefix::Inline(prefix) => prefix.as_ref().to_vec(),
                    sark_h3::frame::Prefix::Owned(bytes) => bytes,
                },
                payload.map(Buffer::Owned),
            ),
            Content::Data { length, payload } => {
                (TYPE_DATA.try_prefix(length).expect("DATA prefix"), payload)
            }
        };
        if let Some(payload) = payload {
            match payload {
                Buffer::Inline(payload) => bytes.extend_from_slice(payload.as_ref()),
                Buffer::Owned(payload) => bytes.extend_from_slice(&payload),
                Buffer::Copied(payload) => bytes.extend_from_slice(payload.as_slice()),
                Buffer::Allocated(payload) => bytes.extend_from_slice(payload.as_ref()),
                Buffer::Complete(payload) => bytes.extend_from_slice(payload.as_ref()),
                Buffer::Retained(payload) => {
                    for segment in &payload {
                        bytes.extend_from_slice(segment);
                    }
                }
            }
        }
        bytes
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
                    sark_h3::frame::Prefix::Inline(_) => hold::Charge::default(),
                    sark_h3::frame::Prefix::Owned(bytes) => owned(bytes),
                },
                payload.as_ref(),
            ),
            Content::Data {
                payload: Some(Buffer::Retained(_)),
                ..
            } => return None,
            Content::Data { payload, .. } => {
                return Some(match payload {
                    Some(payload) => hold::Charge::from(payload),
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
