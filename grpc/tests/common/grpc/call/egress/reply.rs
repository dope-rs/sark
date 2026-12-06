use std::{net::SocketAddr, ops::ControlFlow, ptr};

use o3::buffer::storage::inline;

use sark_core::manifold::stream::{Boundary, Section};
use sark_grpc::{message, message::Compression};
use sark_h2::{
    conn::{self, config, event},
    frame::{Ack, numbers::ErrorCode},
    stream::Id,
};
use sark_http::{field, field::metadata::packed};

use crate::common::{
    codec::{Bytes, Parse},
    grpc::wire::{Failure, Peer},
};

#[derive(Debug)]
pub enum Error {
    Peer(Failure),
    Protocol(conn::Error),
    Field(field::Error),
    Frame(message::Error),
    Fence {
        opaque: [u8; 8],
        sent: bool,
    },
    Send {
        actual: ControlFlow<conn::DataBlock, usize>,
        expected: usize,
    },
    Reset {
        stream: Id,
        code: ErrorCode,
    },
    Decode(Parse),
    MissingStatus,
    Status(sark_grpc::Status),
}

pub struct Reply {
    pub messages: Vec<Vec<u8>>,
    pub headers: Vec<(Section, packed::Decoded)>,
}

impl Reply {
    pub fn status(&self) -> Result<sark_grpc::Status, Error> {
        let (_, fields) = self.headers.last().ok_or(Error::MissingStatus)?;
        sark_grpc::Status::from_fields(fields).map_err(Error::Status)
    }

    pub fn try_exchange(
        addr: SocketAddr,
        path: &[u8],
        messages: &[&[u8]],
        end: bool,
    ) -> Result<Self, Error> {
        let mut peer = Peer::try_config(addr, config::Config::default()).map_err(Error::Peer)?;
        Self::try_reuse(&mut peer, path, messages, end)
    }

    pub fn try_reuse(
        peer: &mut Peer,
        path: &[u8],
        messages: &[&[u8]],
        end: bool,
    ) -> Result<Self, Error> {
        let mut request = Vec::new();
        for message in messages {
            Bytes::try_frame(Compression::Plain, message, &mut request).map_err(Error::Frame)?;
        }
        let stream = peer
            .client
            .streams()
            .headers()
            .request(
                Peer::try_headers(path).map_err(Error::Field)?,
                Boundary::More,
            )
            .map_err(Error::Protocol)?;
        peer.client
            .control()
            .ping(*b"reserved")
            .map_err(Error::Protocol)?;
        peer.try_flush().map_err(Error::Peer)?;

        let mut wire = Vec::new();
        let mut heads = Vec::new();
        let mut finished = false;
        let mut reserved = false;
        let mut sent = false;
        while !finished {
            peer.try_read().map_err(Error::Peer)?;
            while let Some(mut received) = peer.client.next_event() {
                let result = match unsafe { received.get_mut() } {
                    event::Event::Ping {
                        ack: Ack::Complete,
                        opaque,
                    } => {
                        if *opaque != *b"reserved" || reserved {
                            Err(Error::Fence {
                                opaque: *opaque,
                                sent,
                            })
                        } else {
                            reserved = true;
                            Ok(())
                        }
                    }
                    event::Event::StreamReset {
                        stream_id: id,
                        error,
                        ..
                    } if id.id() == stream => Err(Error::Reset {
                        stream,
                        code: *error,
                    }),
                    event::Event::Data {
                        stream_id: id,
                        data,
                        ..
                    } if id.id() == stream => {
                        while !data.is_empty() {
                            let mut bytes: inline::Bytes = inline::Bytes::new();
                            data.copy_prefix(&mut bytes);
                            wire.extend_from_slice(bytes.as_ref());
                        }
                        Ok(())
                    }
                    event::Event::Trailers {
                        stream_id: id,
                        head,
                        boundary,
                    } => {
                        let (id, boundary) = (id.id(), *boundary);
                        let head = unsafe { ptr::read(head) };
                        unsafe { received.finish::<false>(None) };
                        if id == stream {
                            heads.push((Section::Trailing, head.into_parts().0));
                            finished = matches!(boundary, Boundary::End);
                        }
                        continue;
                    }
                    event::Event::Head {
                        stream_id: id,
                        head,
                        boundary,
                    } => {
                        let (id, boundary) = (id.id(), *boundary);
                        let head = unsafe { ptr::read(head) };
                        unsafe { received.finish::<false>(None) };
                        if id == stream {
                            heads.push((Section::Initial, head.into_parts().0));
                            finished = matches!(boundary, Boundary::End);
                        }
                        continue;
                    }
                    _ => Ok(()),
                };
                received.discard();
                result?;
            }
            if reserved && !sent {
                if !finished && (!request.is_empty() || end) {
                    let actual = peer
                        .client
                        .streams()
                        .try_send(
                            stream,
                            &request,
                            if end { Boundary::End } else { Boundary::More },
                        )
                        .map_err(Error::Protocol)?;
                    if !matches!(actual, ControlFlow::Continue(written) if written == request.len())
                    {
                        return Err(Error::Send {
                            actual,
                            expected: request.len(),
                        });
                    }
                }
                sent = true;
            }
            peer.try_flush().map_err(Error::Peer)?;
        }
        Ok(Self {
            messages: Bytes::try_messages(&wire).map_err(Error::Decode)?,
            headers: heads,
        })
    }
}
