use std::cell::Cell;

use o3::buffer::{pool, storage};
use prost::Message;
use sark_grpc::{Codec, Status, encode, message};

pub const TRUNCATED: &[u8] = b"\x0a\x01x\x0a\x02y";

#[derive(Message)]
#[prost(skip_debug)]
pub struct Packet {
    #[prost(bytes = "vec", tag = "1")]
    pub data: Vec<u8>,
}

pub struct Probe {
    pub encodes: Cell<usize>,
    pub bytes: Vec<u8>,
}

pub struct Observed;

impl Codec for Observed {
    type Encode = Probe;
    type Decode<'d> = ();

    fn encode(&mut self, item: &Probe, target: pool::Span) -> Result<storage::Shared, Status> {
        item.encodes.set(item.encodes.get() + 1);
        encode::Bytes.encode(&item.bytes, target)
    }

    fn decode(&mut self, _: message::Frame<'_>) -> Result<(), Status> {
        Ok(())
    }
}
