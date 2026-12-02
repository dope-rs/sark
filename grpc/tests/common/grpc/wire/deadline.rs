use o3::buffer::storage::inline;
use sark_core::manifold::stream::Boundary;
use sark_grpc::{Code, Status};
use sark_h2::{conn::event::Event, frame::numbers::ErrorCode, stream::Id};
use sark_http::field::{self, Entry, Lower, Value};

use super::{Failure, Peer};

pub fn try_fields<'a>(
    path: &'a [u8],
    timeout: Option<&'a [u8]>,
) -> Result<Vec<Entry<'a>>, field::Error> {
    let mut fields = Vec::from(Peer::try_headers(path)?);
    if let Some(timeout) = timeout {
        fields.push(Entry::new(
            field::literal!(Lower::try_bytes(b"grpc-timeout")),
            Value::try_bytes(timeout)?,
        ));
    }
    Ok(fields)
}

#[derive(Default)]
pub struct Response {
    pub body: Vec<u8>,
    pub code: Option<Code>,
    pub reset: Option<ErrorCode>,
}

pub fn try_replies(peer: &mut Peer, ids: &[Id]) -> Result<Vec<Response>, Failure> {
    let mut replies: Vec<_> = ids.iter().map(|_| Response::default()).collect();
    while replies
        .iter()
        .any(|reply| reply.code.is_none() && reply.reset.is_none())
    {
        peer.try_flush()?;
        peer.try_read()?;
        while let Some(mut event) = peer.client.ingress().poll_event() {
            let (stream, fields) = match &mut event {
                Event::Data {
                    stream_id, data, ..
                } => {
                    if let Some((_, reply)) = ids
                        .iter()
                        .zip(&mut replies)
                        .find(|(id, _)| **id == stream_id.id())
                    {
                        while !data.is_empty() {
                            let mut bytes: inline::Bytes = inline::Bytes::new();
                            data.copy_prefix(&mut bytes);
                            reply.body.extend_from_slice(bytes.as_ref());
                        }
                    }
                    continue;
                }
                Event::Head {
                    stream_id,
                    head,
                    boundary: Boundary::End,
                } => (stream_id, head.fields()),
                Event::Trailers {
                    stream_id,
                    head,
                    boundary: Boundary::End,
                } => (stream_id, head.fields()),
                Event::StreamReset {
                    stream_id, error, ..
                } => {
                    if let Some((_, reply)) = ids
                        .iter()
                        .zip(&mut replies)
                        .find(|(id, _)| **id == stream_id.id())
                    {
                        reply.reset = Some(*error);
                    }
                    continue;
                }
                _ => continue,
            };
            if let Some((_, reply)) = ids
                .iter()
                .zip(&mut replies)
                .find(|(id, _)| **id == stream.id())
            {
                reply.code = Some(
                    Status::from_fields(fields)
                        .map_err(Failure::Response)?
                        .code(),
                );
            }
        }
    }
    Ok(replies)
}
