use dope_quic::wire::stream::Id;
use o3::{alloc, buffer::write::Sink};
use sark_h3::{
    frame::{Prefix, STREAM_TYPE_QPACK_ENCODER},
    qpack::encoder::Encoder,
};
use sark_http::literal;

use crate::common::{
    conn::build,
    field::{REQUEST, entry},
};

#[derive(Clone, Copy)]
pub enum Kind {
    Request,
    Response,
}

impl Kind {
    pub fn try_blocked(self, stream: Id) -> Result<(Vec<u8>, Prefix), build::Error> {
        let field = literal!(entry(b"x-dynamic", b"retained"));
        let mut encoder = Encoder::try_table(256).map_err(build::Error::Encoder)?;
        encoder.set_blocked(1);
        let mut first = Vec::new();
        encoder
            .encode(stream.get(), [field], &mut first)
            .map_err(build::Error::Encode)?;
        let code = encoder.take_wire();
        let mut block = Vec::new();
        let [method, scheme, host, path] = REQUEST;
        match self {
            Kind::Request => encoder
                .encode(
                    stream.get(),
                    [method, scheme, host, path, field],
                    &mut block,
                )
                .map_err(build::Error::Encode)?,
            Kind::Response => encoder
                .encode(
                    stream.get(),
                    [literal!(entry(b":status", b"200")), field],
                    &mut block,
                )
                .map_err(build::Error::Encode)?,
        }
        Ok((block, code))
    }
}
pub trait Wire {
    fn try_wire(&self) -> Result<Vec<u8>, alloc::Error>;
}
impl Wire for Prefix {
    fn try_wire(&self) -> Result<Vec<u8>, alloc::Error> {
        let mut wire = Vec::new();
        wire.write_slices([STREAM_TYPE_QPACK_ENCODER.pack().as_ref(), self])?;
        Ok(wire)
    }
}
