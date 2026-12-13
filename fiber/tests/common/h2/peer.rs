use std::{
    io::{self, Write as _},
    iter,
    net::{SocketAddr, TcpStream},
    num::NonZero,
    ops::ControlFlow,
    task::Poll,
    thread,
    time::Duration,
};

use o3::alloc;
use sark_core::manifold::stream::Boundary;
use sark_grpc::{Status, metadata::Metadata, protocol::request};
use sark_h2::{
    conn::{
        self, config,
        event::Event,
        machine::{Connection, streams::Limit},
    },
    frame::{
        self, controls,
        layout::{Header, Headers},
        numbers, payload,
    },
    stream::Id,
};
use sark_http::field::metadata::block::Response;
use sark_http::field::metadata::map::Owned;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Alloc(alloc::Error),
    Config(config::Error),
    Connection(conn::Error),
    Rpc(Status),
    Parse(numbers::ParseError),
    Closed,
    MissingHeaders,
    OpenHeaders,
    Frame {
        kind: numbers::Type,
        stream: Id,
    },
    UnknownStream(Id),
    Blocked(conn::DataBlock),
    Incomplete {
        sent: usize,
        expected: usize,
    },
    StreamReset {
        stream: Id,
        error: numbers::ErrorCode,
    },
    GoAway,
    Status {
        found: Vec<bool>,
        expected: Vec<u8>,
    },
}

pub struct Peer<'a, 'd, W = TcpStream> {
    pub socket: &'a mut W,
    pub client: &'a mut Connection<'d, Response>,
}
impl<'a, 'd, W: io::Write> Peer<'a, 'd, W> {
    pub fn new(socket: &'a mut W, client: &'a mut Connection<'d, Response>) -> Self {
        Self { socket, client }
    }

    pub fn try_flush(&mut self) -> Result<(), Error> {
        loop {
            let output = self.client.protocol().output().0;
            if output.is_empty() {
                return self.socket.flush().map_err(Error::Io);
            }
            self.socket.write_all(output).map_err(Error::Io)?;
            let length = output.len();
            self.client.consume(length);
        }
    }

    pub fn try_send(&mut self, stream: Id, bytes: &[u8], boundary: Boundary) -> Result<(), Error> {
        let (key, _) = self
            .client
            .state()
            .streams()
            .get(stream)
            .ok_or(Error::UnknownStream(stream))?;
        let mut offset = 0;
        loop {
            let outcome = self
                .client
                .egress()
                .try_to(key, &bytes[offset..], &[], boundary, Limit::MAX)
                .map_err(Error::Connection)?;
            let sent = match outcome {
                ControlFlow::Continue(0) => {
                    if offset != bytes.len() {
                        return Err(Error::Incomplete {
                            sent: offset,
                            expected: bytes.len(),
                        });
                    }
                    return Ok(());
                }
                ControlFlow::Continue(sent) => sent,
                ControlFlow::Break(cause) => return Err(Error::Blocked(cause)),
            };
            offset += sent;
            if offset == bytes.len() {
                return Ok(());
            }
        }
    }

    pub fn try_fragment(&mut self, fragment: NonZero<usize>) -> Result<(), Error> {
        let (stream, client) = (&mut *self.socket, &mut *self.client);
        use sark_h2::frame::{self, layout, numbers, payload};
        use sark_http::preface::CLIENT;

        let fragment = fragment.get();
        let output = client.protocol().output().0;
        let mut offset = if output.starts_with(CLIENT) {
            CLIENT.len()
        } else {
            0
        };
        let mut frame = None;
        while offset < output.len() {
            let header = layout::Header::parse(&output[offset..]).map_err(Error::Parse)?;
            let total = frame::HEADER_LEN + header.length.into_usize();
            if header.kind == numbers::Type::Headers {
                frame = Some((offset, header, total));
                break;
            }
            offset += total;
        }
        let (offset, header, total) = frame.ok_or(Error::MissingHeaders)?;
        if !header.flags.contains(numbers::Flags::END_HEADERS) {
            return Err(Error::OpenHeaders);
        }
        let start = offset + frame::HEADER_LEN;
        let end = offset + total;
        let block = output
            .get(start..end)
            .ok_or(Error::Parse(numbers::ParseError::Need {
                actual: output.len(),
                required: end,
            }))?;
        let len = fragment.min(block.len());
        let write = |stream: &mut W, bytes: &[u8]| -> io::Result<()> {
            if bytes.is_empty() {
                return Ok(());
            }
            stream.write_all(bytes)?;
            thread::sleep(Duration::from_millis(2));
            Ok(())
        };
        write(stream, &output[..offset]).map_err(Error::Io)?;
        let mut first = Vec::with_capacity(frame::HEADER_LEN + len);
        let boundary = if header.flags.contains(numbers::Flags::END_STREAM) {
            Boundary::End
        } else {
            Boundary::More
        };
        let chain = if len == block.len() {
            frame::Block::End
        } else {
            frame::Block::More
        };
        layout::Headers::new(header.stream_id, boundary, chain, None, &block[..len])
            .map_err(Error::Parse)?
            .encode(&mut first)
            .map_err(Error::Alloc)?;
        write(stream, &first).map_err(Error::Io)?;
        let rest = &block[len..];
        let chunks = rest.chunks(fragment);
        let count = chunks.len();
        for (index, chunk) in chunks.enumerate() {
            let mut next = Vec::with_capacity(frame::HEADER_LEN + chunk.len());
            let chain = if index + 1 == count {
                frame::Block::End
            } else {
                frame::Block::More
            };
            payload::Continuation::new(header.stream_id, chain, chunk)
                .ok_or(Error::Frame {
                    kind: numbers::Type::Continuation,
                    stream: header.stream_id,
                })?
                .encode(&mut next)
                .map_err(Error::Alloc)?;
            write(stream, &next).map_err(Error::Io)?;
        }
        write(stream, &output[end..]).map_err(Error::Io)?;
        let written = output.len();
        client.consume(written);

        Ok(())
    }
}

impl<'d> Peer<'_, 'd> {
    pub fn try_event(
        client: &mut Connection<'d, Response>,
    ) -> Result<Option<Event<'d, Response>>, Error> {
        loop {
            if let Some(incoming) = client.next_event() {
                return Ok(Some(incoming.take()));
            }
            if client
                .ingress()
                .resume()
                .map_err(Error::Connection)?
                .is_pending()
            {
                return Ok(None);
            }
        }
    }

    pub fn try_rpc(&mut self) -> Result<(), Error> {
        use crate::common::h2::tls::UNARY;
        let metadata = Metadata::new();
        let fields =
            request::Fields::new(UNARY, Some(b"localhost"), &metadata).map_err(Error::Rpc)?;
        let stream = self
            .client
            .egress()
            .request(fields, Boundary::More)
            .map_err(Error::Connection)?;
        self.try_send(stream, &[0; 5], Boundary::End)?;
        self.try_flush()?;
        let (fields, body) = self.try_response(stream)?;
        self.try_flush()?;
        for (name, value) in [
            (b":status".as_slice(), b"200".as_slice()),
            (b"grpc-status", b"0"),
        ] {
            assert!(
                fields
                    .iter()
                    .any(|field| field.name == name && field.value == value)
            );
        }
        assert_eq!(body, b"\0\0\0\0\x18\x08\x01\x12\x14abcdefghijklmnopqrst");
        Ok(())
    }

    pub fn try_connect(
        addr: SocketAddr,
        timeout: Duration,
    ) -> Result<(TcpStream, Connection<'d, Response>), Error> {
        let socket = Self::try_open(addr, timeout).map_err(Error::Io)?;
        let client = Connection::<Response>::try_new().map_err(Error::Config)?;
        Ok((socket, client))
    }
    pub fn try_open(addr: SocketAddr, timeout: Duration) -> io::Result<TcpStream> {
        let socket = TcpStream::connect(addr)?;
        socket.set_read_timeout(Some(timeout))?;
        Ok(socket)
    }

    pub fn try_faults(&mut self, stream: Id) -> Result<(), Error> {
        self.try_flush()?;
        let mut output = Vec::new();
        Headers::new(stream, Boundary::End, frame::Block::End, None, &[0x82])
            .map_err(Error::Parse)?
            .encode(&mut output)
            .map_err(Error::Alloc)?;
        output.extend_from_slice(
            &Header {
                length: numbers::Length::ZERO,
                kind: numbers::Type::Headers,
                flags: numbers::Flags(numbers::Flags::END_HEADERS),
                stream_id: Id::CONNECTION,
            }
            .wire_bytes(),
        );
        self.socket.write_all(&output).map_err(Error::Io)?;
        Ok(())
    }
}

impl<'d, W: io::Read + io::Write> Peer<'_, 'd, W> {
    pub fn try_settings(&mut self) -> Result<(), Error> {
        self.try_flush()?;
        let mut input = [0; 4096];
        loop {
            let read = self.socket.read(&mut input).map_err(Error::Io)?;
            if read == 0 {
                return Err(Error::Closed);
            }
            let _ = self
                .client
                .ingress()
                .ingest(&input[..read])
                .map_err(Error::Connection)?;
            let mut applied = false;
            while let Some(event) = Peer::try_event(&mut *self.client)? {
                applied |= matches!(event, Event::SettingsApplied);
            }
            self.try_flush()?;
            if applied {
                return Ok(());
            }
        }
    }

    pub fn try_pause(&mut self) -> Result<(), Error> {
        let mut output = Vec::new();
        controls::Settings::new(frame::Ack::Required, &[0, 4, 0, 0, 0, 0])
            .ok_or(Error::Frame {
                kind: numbers::Type::Settings,
                stream: Id::CONNECTION,
            })?
            .encode(&mut output)
            .map_err(Error::Alloc)?;
        self.socket.write_all(&output).map_err(Error::Io)
    }

    pub fn try_credit(&mut self, stream: Id, delta: numbers::Increment) -> Result<(), Error> {
        let mut output = Vec::new();
        payload::Payload::WindowUpdate(payload::WindowUpdate {
            stream_id: stream,
            increment: delta,
        })
        .encode(&mut output)
        .map_err(Error::Alloc)?;
        self.socket.write_all(&output).map_err(Error::Io)
    }

    pub fn try_next(&mut self, input: &mut [u8]) -> Result<Event<'d, Response>, Error> {
        loop {
            if let Some(event) = Peer::try_event(self.client)? {
                return Ok(event);
            }
            self.try_flush()?;
            let read = self.socket.read(input).map_err(Error::Io)?;
            if read == 0 {
                return Err(Error::Closed);
            }
            let _ = self
                .client
                .ingress()
                .ingest(&input[..read])
                .map_err(Error::Connection)?;
        }
    }

    pub fn try_response(&mut self, wanted: Id) -> Result<(Vec<Owned>, Vec<u8>), Error> {
        let mut headers = Vec::new();
        let mut body = Vec::new();
        let mut input = [0; 16 << 10];
        loop {
            let (fields, boundary) = match self.try_next(&mut input)? {
                Event::Head {
                    stream_id: stream,
                    head,
                    boundary,
                } if stream == wanted => (head.into_parts().0, boundary),
                Event::Trailers {
                    stream_id: stream,
                    head,
                    boundary,
                } if stream == wanted => (head.into_parts().0, boundary),
                Event::Data {
                    stream_id: stream,
                    data,
                    boundary,
                } if stream == wanted => {
                    for segment in data.chunks() {
                        body.extend_from_slice(segment);
                    }
                    if matches!(boundary, Boundary::End) {
                        return Ok((headers, body));
                    }
                    continue;
                }
                Event::StreamReset {
                    stream_id: stream,
                    error,
                    ..
                } if stream == wanted => {
                    return Err(Error::StreamReset {
                        stream: stream.id(),
                        error,
                    });
                }
                Event::GoAway { .. } => return Err(Error::GoAway),
                _ => continue,
            };
            headers.extend(fields.try_to_owned().map_err(Error::Alloc)?);
            if matches!(boundary, Boundary::End) {
                return Ok((headers, body));
            }
        }
    }

    pub fn try_reset(&mut self, wanted: Id) -> Result<numbers::ErrorCode, Error> {
        let mut input = [0; 16 << 10];
        loop {
            if let Event::StreamReset {
                stream_id: stream,
                error,
                ..
            } = self.try_next(&mut input)?
                && stream == wanted
            {
                return Ok(error);
            }
        }
    }

    pub fn try_statuses(
        &mut self,
        wanted: &[Id],
        status: &[u8],
    ) -> Result<(Vec<usize>, Vec<Vec<u8>>), Error> {
        let mut bodies = iter::repeat_with(Vec::new)
            .take(wanted.len())
            .collect::<Vec<_>>();
        let mut ok = vec![false; wanted.len()];
        let mut done = vec![false; wanted.len()];
        let mut order = Vec::with_capacity(wanted.len());
        let mut input = [0; 16 << 10];
        while order.len() != wanted.len() {
            let read = self.socket.read(&mut input).map_err(Error::Io)?;
            if read == 0 {
                return Err(Error::Closed);
            }
            let mut result = self.client.ingress().ingest(&input[..read]);
            loop {
                let mut drained = false;
                while let Some(event) = self.client.next_event() {
                    drained = true;
                    let (stream, fields, boundary) = match *event.get() {
                        Event::Head {
                            stream_id: id,
                            ref head,
                            boundary,
                        } => (id, head.fields(), boundary),
                        Event::Trailers {
                            stream_id: id,
                            ref head,
                            boundary,
                        } => (id, head.fields(), boundary),
                        Event::Data {
                            stream_id: stream,
                            ref data,
                            boundary,
                        } => {
                            let Some(index) = wanted.iter().position(|wanted| *wanted == stream)
                            else {
                                event.discard();
                                continue;
                            };
                            for segment in data.chunks() {
                                bodies[index].extend_from_slice(segment);
                            }
                            if matches!(boundary, Boundary::End) && !done[index] {
                                done[index] = true;
                                order.push(index);
                            }
                            event.discard();
                            continue;
                        }
                        Event::StreamReset {
                            stream_id: stream,
                            error,
                            ..
                        } if wanted.contains(&stream.id()) => {
                            event.discard();
                            return Err(Error::StreamReset {
                                stream: stream.id(),
                                error,
                            });
                        }
                        Event::GoAway { .. } => {
                            event.discard();
                            return Err(Error::GoAway);
                        }
                        _ => {
                            event.discard();
                            continue;
                        }
                    };
                    let Some(index) = wanted.iter().position(|wanted| *wanted == stream) else {
                        event.discard();
                        continue;
                    };
                    ok[index] = fields
                        .iter()
                        .any(|field| field.name == b":status" && field.value == status);
                    if matches!(boundary, Boundary::End) && !done[index] {
                        done[index] = true;
                        order.push(index);
                    }
                    event.discard();
                }
                match result {
                    Ok(Poll::Pending) => break,
                    Ok(Poll::Ready(())) => result = self.client.ingress().resume(),
                    Err(error) if drained && error.is_pressure() => {
                        result = self.client.ingress().resume();
                    }
                    Err(error) => return Err(Error::Connection(error)),
                }
            }
            self.try_flush()?;
        }
        if !ok.iter().all(|status| *status) {
            return Err(Error::Status {
                found: ok,
                expected: status.to_vec(),
            });
        }
        Ok((order, bodies))
    }
}
