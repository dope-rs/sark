use std::option;

use sark_core::http::field::metadata::{Metadata, map::record::Entry};
use sark_core::manifold::stream::Boundary;
use sark_grpc::{Code, Status, message::Compression};
use sark_h2::{
    conn::event::Event,
    frame::{Ack, numbers::ErrorCode},
    stream::Id,
};

use crate::common::support::grpc::{
    codec::Frames as _,
    wire::{Failure, Peer},
};

const RESPONSE: [Entry<'_>; 2] = [
    Entry::new(b":status", b"200"),
    Entry::new(b"content-type", b"application/grpc+proto"),
];

struct Trailer<'a>(Option<Entry<'a>>);

impl Metadata for Trailer<'_> {
    type Iter<'a>
        = option::IntoIter<Entry<'a>>
    where
        Self: 'a;

    fn fields(&self) -> Self::Iter<'_> {
        self.0.into_iter()
    }
}

#[derive(Default)]
pub struct Response {
    pub body: Vec<u8>,
    pub code: Option<Code>,
    pub reset: Option<ErrorCode>,
    pub trailers_only: bool,
}

impl Response {
    pub fn try_reuse(peer: &mut Peer, path: &[u8], messages: &[&[u8]]) -> Result<Self, Failure> {
        let mut body = Vec::new();
        for message in messages {
            body.try_frame(Compression::Plain, message)
                .map_err(Failure::Frame)?;
        }
        let fields = Peer::try_headers(path).map_err(Failure::Field)?;
        let id = peer
            .client
            .egress()
            .request(fields, Boundary::More)
            .map_err(Failure::Protocol)?;
        peer.client.ping(*b"reserved").map_err(Failure::Protocol)?;
        let reply = Self::try_read(peer, id, Some(&body))?;
        peer.try_flush()?;
        if let Some(code) = reply.reset {
            return Err(Failure::Reset { stream: id, code });
        }
        Ok(reply)
    }

    pub fn try_read(peer: &mut Peer, id: Id, request: Option<&[u8]>) -> Result<Self, Failure> {
        let mut reply = Self::default();
        let mut sent = false;
        loop {
            peer.try_flush()?;
            peer.try_read()?;
            let mut ready = false;
            while let Some(event) = peer.client.next_event() {
                let status = match event.get() {
                    Event::Ping {
                        ack: Ack::Complete,
                        opaque,
                    } if request.is_some() => {
                        if *opaque != *b"reserved" || ready || sent {
                            let opaque = *opaque;
                            event.discard();
                            return Err(Failure::Fence { opaque, sent });
                        }
                        ready = true;
                        None
                    }
                    Event::Data {
                        stream_id: key,
                        data,
                        ..
                    } if key.id() == id => {
                        for bytes in data.chunks() {
                            reply.body.extend_from_slice(bytes);
                        }
                        None
                    }
                    Event::Head {
                        stream_id: key,
                        head,
                        boundary: Boundary::End,
                    } if key.id() == id && request.is_some() => {
                        Some(Status::from_fields(head.fields()))
                    }
                    Event::Head {
                        stream_id: key,
                        head,
                        boundary: Boundary::End,
                    } if key.id() == id => {
                        reply.trailers_only = true;
                        let mut fields = head.fields().iter();
                        assert!(fields.by_ref().take(RESPONSE.len()).eq(RESPONSE));
                        let trailer = Trailer(fields.next());
                        assert!(fields.next().is_none());
                        let status = Status::from_fields(&trailer);
                        if let (Some(field), Ok(status)) = (trailer.0, &status) {
                            assert_eq!(field.value, status.code().into_u8().to_string().as_bytes());
                        }
                        Some(status)
                    }
                    Event::Trailers {
                        stream_id: key,
                        head,
                        boundary: Boundary::End,
                    } if key.id() == id => Some(Status::from_fields(head.fields())),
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
                event.discard();
                if let Some(status) = status {
                    reply.code = Some(status.map_err(Failure::Response)?.code());
                }
            }
            if reply.code.is_some() || reply.reset.is_some() {
                return Ok(reply);
            }
            if ready && let Some(body) = request {
                peer.try_send(id, body, Boundary::End)?;
                sent = true;
            }
        }
    }
}
