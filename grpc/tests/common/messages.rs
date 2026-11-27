use std::cell::Cell;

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
    type Decode<'a, 'd> = Vec<u8> where 'd: 'a;
    type Owned<'d> = Vec<u8>;

    fn encode<S: encode::Sink>(&mut self, item: &Probe, sink: S) -> Result<S::Output, Status> {
        item.encodes.set(item.encodes.get() + 1);
        sink.try_slices([item.bytes.as_slice()])
    }

    fn decode<'a, 'd: 'a>(
        &mut self,
        input: &'a message::Frame<'d>,
    ) -> Result<Self::Decode<'a, 'd>, Status> {
        super::codec::Bytes.decode(input)
    }

    fn decode_frame<'d>(
        &mut self,
        frame: message::Frame<'d>,
    ) -> Result<Self::Owned<'d>, Status> {
        super::codec::Bytes.decode_frame(frame)
    }
}
