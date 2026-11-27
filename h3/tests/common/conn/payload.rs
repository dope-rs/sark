use dope_quic::wire::varint::VarInt;
use o3::{
    alloc,
    buffer::{hold, segments::source::Sequence},
};
use sark_h3::{
    conn::{
        event::{Event, Identity},
        output,
        output::{Content, WritePayload, WritePrefix},
    },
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

pub trait Data<'d> {
    fn into_data(self) -> Option<Sequence<'d>>;
}
impl<'d, S, B, I: Identity> Data<'d> for Option<Event<'d, S, B, I>> {
    fn into_data(self) -> Option<Sequence<'d>> {
        match self {
            Some(Event::Data { data, .. }) => Some(data),
            _ => None,
        }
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
                    WritePrefix::Inline(prefix) => prefix.as_ref().to_vec(),
                    WritePrefix::Owned(bytes) => bytes,
                },
                payload.map(WritePayload::Owned),
            ),
            Content::Data { length, payload } => (
                TYPE_DATA.try_prefix(length).expect("DATA prefix"),
                Some(payload),
            ),
        };
        if let Some(payload) = payload {
            match payload {
                WritePayload::Owned(payload) => bytes.extend_from_slice(&payload),
                WritePayload::Retained(payload) => {
                    for segment in payload.segments() {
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
                    WritePrefix::Inline(_) => hold::Charge::default(),
                    WritePrefix::Owned(bytes) => owned(bytes),
                },
                payload.as_ref(),
            ),
            Content::Data {
                payload: WritePayload::Owned(bytes),
                ..
            } => (hold::Charge::default(), Some(bytes)),
            Content::Data {
                payload: WritePayload::Retained(_),
                ..
            } => return None,
        };
        let body = payload.map_or(hold::Charge::default(), owned);
        Some(hold::Charge {
            logical_bytes: prefix.logical_bytes + body.logical_bytes,
            resident_bytes: prefix.resident_bytes + body.resident_bytes,
            owners: prefix.owners + body.owners,
        })
    }
}
