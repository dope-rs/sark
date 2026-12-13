use dope_quic::wire::{stream::Id, varint::VarInt};
use o3::{alloc, buffer::write::Sink};
use sark_core::manifold::stream::Boundary;
use sark_core::{
    http::field::{
        self,
        metadata::{block, section::rules},
    },
    literal,
};
use sark_h3::{
    conn::{Connection, event::Role, io::Send},
    frame::{self, STREAM_TYPE_PUSH, TYPE_PUSH_PROMISE},
};

use crate::common::{
    field::{REQUEST, entry},
    message::Frame as _,
    stream::{Error, Stream as _},
};

#[derive(Clone, Copy)]
pub struct Authority;

impl Authority {
    pub const FIELDS: [field::Entry<'static>; 4] = [
        REQUEST[0],
        REQUEST[1],
        literal!(entry(b":path", b"/asset")),
        REQUEST[2],
    ];

    pub fn try_request<'d>(
        maximum: u64,
    ) -> Result<Connection<'d, rules::RetainRaw, Self, block::Response>, Error> {
        let mut conn = Connection::with_push::<Self>().map_err(Error::Config)?;
        conn.allow_push(Role::Client, maximum)?;
        Send::new(&mut conn)
            .headers(Id::ZERO, Self, Boundary::End)
            .map_err(Error::Connection)?;
        Ok(conn)
    }
}

impl rules::Push for Authority {
    const SCHEMES: Option<&[&[u8]]> = Some(&[b"https"]);
    const AUTHORITIES: Option<&[&[u8]]> = Some(&[b"example.test"]);
}

impl field::Source for Authority {
    fn emit<'field, Out: field::Sink<'field>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        Self::FIELDS.emit(sink)
    }
}

pub trait Push {
    fn try_stream(self, frames: &[u8]) -> Result<Vec<u8>, alloc::Error>;
    fn try_promise(self, block: &[u8]) -> Result<Vec<u8>, frame::EncodeError>;
}
impl Push for VarInt {
    fn try_stream(self, frames: &[u8]) -> Result<Vec<u8>, alloc::Error> {
        let mut wire = Vec::new();
        wire.write_slices([
            STREAM_TYPE_PUSH.pack().as_ref(),
            self.pack().as_ref(),
            frames,
        ])?;
        Ok(wire)
    }
    fn try_promise(self, block: &[u8]) -> Result<Vec<u8>, frame::EncodeError> {
        let mut payload = Vec::new();
        payload
            .write_slices([self.pack().as_ref(), block])
            .map_err(|error| frame::EncodeError::Reserve {
                required: usize::from(self.encoded_len()) + block.len(),
                error,
            })?;
        payload.try_frame(TYPE_PUSH_PROMISE)
    }
}
