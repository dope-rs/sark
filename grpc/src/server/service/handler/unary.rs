use crate::server::service::{self, handler::modes};

pub fn decode<'a, 'd: 'a, C: crate::Codec>(
    codec: &mut C,
    request: service::Request<'a, 'd>,
) -> Result<modes::Request<C::Decode<'a, 'd>>, crate::Status> {
    let message = request.messages.try_one()?;
    Ok(modes::Request {
        stream_id: request.stream_id,
        head: request.head,
        body: crate::Codec::decode(codec, message)?,
        trailers: request.trailers,
    })
}

pub(in crate::server) fn own<'d, C: crate::Codec>(
    codec: &mut C,
    request: service::Request<'_, 'd>,
) -> Result<modes::Request<C::Owned<'d>>, crate::Status> {
    let message = request.messages.into_frame()?;
    Ok(modes::Request {
        stream_id: request.stream_id,
        head: request.head,
        body: crate::Codec::decode_frame(codec, message)?,
        trailers: request.trailers,
    })
}
