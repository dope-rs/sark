use o3::buffer::storage::inline;
use sark_core::manifold::stream::Boundary;
use sark_grpc::{Code, Status};
use sark_h2::{conn::event::Event, frame::numbers::ErrorCode, stream::Id};

use crate::common::grpc::wire::{Failure, Peer};

#[derive(Default)]
pub struct Response {
    pub body: Vec<u8>,
    pub code: Option<Code>,
    pub reset: Option<ErrorCode>,
}

impl Response {
    pub fn try_read(peer: &mut Peer, id: Id) -> Result<Self, Failure> {
        let mut reply = Self::default();
        while reply.code.is_none() && reply.reset.is_none() {
            peer.try_flush()?;
            peer.try_read()?;
            while let Some(mut event) = peer.client.next_event() {
                let fields = match unsafe { event.get_mut() } {
                    Event::Data {
                        stream_id: key,
                        data,
                        ..
                    } if key.id() == id => {
                        while !data.is_empty() {
                            let mut bytes: inline::Bytes = inline::Bytes::new();
                            data.copy_prefix(&mut bytes);
                            reply.body.extend_from_slice(bytes.as_ref());
                        }
                        None
                    }
                    Event::Head {
                        stream_id: key,
                        head,
                        boundary: Boundary::End,
                    } if key.id() == id => Some(head.fields()),
                    Event::Trailers {
                        stream_id: key,
                        head,
                        boundary: Boundary::End,
                    } if key.id() == id => Some(head.fields()),
                    Event::StreamReset {
                        stream_id: key,
                        error,
                        ..
                    } if key.id() == id => {
                        reply.reset = Some(*error);
                        None
                    }
                    _ => None,
                };
                let code =
                    fields.map(|fields| Status::from_fields(fields).map(|status| status.code()));
                event.discard();
                if let Some(code) = code {
                    reply.code = Some(code.map_err(Failure::Response)?);
                }
            }
        }
        Ok(reply)
    }
}
