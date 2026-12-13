use sark_core::manifold::stream::Boundary;
use sark_core::{
    http::field::metadata::{block::Plan, section::rules::Push},
    literal,
};
use sark_h2::{
    conn::{event::Event, machine::Connection},
    frame::{
        self,
        layout::{Data, Header, Headers},
        numbers::{ErrorCode, Flags, Length, Limit, ParseError, Type},
        payload::{Continuation, Payload, PushPromise},
    },
    stream::Id,
};

use crate::common::{
    Key,
    headers::entry,
    hpack::{Fields, GET},
    protocol::{ReplyError, Session, rules::Build},
};

pub const OK_RESPONSE: &[u8] = &[0x88];

pub const SELF_DEPENDENT_HEADERS: &[u8] = &[
    0, 0, 11, 1, 0x24, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0x82, 0x86, 0x84, 1, 1, b'x',
];

#[derive(Clone, Copy)]
pub struct Authority;

impl Push for Authority {
    const SCHEMES: Option<&[&[u8]]> = Some(&[b"http"]);
    const AUTHORITIES: Option<&[&[u8]]> = Some(&[b"x", b"example.com"]);
}

pub struct Frame<'a> {
    id: u32,
    bytes: &'a [u8],
}

impl<'a> Frame<'a> {
    pub fn max_limit() -> Limit {
        match Limit::new(Length::MAX) {
            Some(limit) => limit,
            None => unreachable!("limit"),
        }
    }

    pub fn try_accept(
        self,
        conn: &mut Connection<'_, Plan>,
        end: Boundary,
    ) -> Result<Key, ReplyError> {
        Session::new(conn)
            .try_feed(self.try_headers(end, frame::Block::End))
            .map_err(ReplyError::Frame)?;
        match Session::new(conn)
            .try_event()
            .map_err(ReplyError::Protocol)?
        {
            Some(Event::Head { stream_id: key, .. }) => Ok(key),
            _ => Err(ReplyError::MissingHeaders),
        }
    }

    pub fn try_get(conn: &mut Connection<'_, Plan>) -> Result<Key, ReplyError> {
        let block = Fields::new(&GET).try_encode().map_err(ReplyError::Hpack)?;
        let key = Frame::new(1, &block).try_accept(conn, Boundary::End)?;
        conn.consume(usize::MAX);
        Ok(key)
    }

    pub fn try_body(conn: &mut Connection<'_, Plan>) -> Result<Key, ReplyError> {
        let key = Self::try_get(conn)?;
        conn.egress()
            .respond_key(key, [literal!(entry(b":status", b"200"))], Boundary::More)
            .map_err(ReplyError::Protocol)?;
        conn.consume(usize::MAX);
        Ok(key)
    }

    pub fn try_header(length: usize, kind: Type, flags: u8, stream: u32) -> Result<Header, Build> {
        Ok(Header {
            length: Length::from_usize(length).ok_or(Build::HeaderLength(length))?,
            kind,
            flags: Flags(flags),
            stream_id: Id::new(stream).ok_or(Build::Stream(stream))?,
        })
    }

    pub const fn new(id: u32, bytes: &'a [u8]) -> Self {
        Self { id, bytes }
    }
    pub fn try_headers(self, boundary: Boundary, chain: frame::Block) -> Result<Vec<u8>, Build> {
        let mut out = Vec::new();
        Headers::new(
            Id::new(self.id).ok_or(Build::Stream(self.id))?,
            boundary,
            chain,
            None,
            self.bytes,
        )
        .map_err(Build::Parse)?
        .encode(&mut out)
        .map_err(Build::Encode)?;
        Ok(out)
    }
    pub fn try_continue(self, chain: frame::Block) -> Result<Vec<u8>, Build> {
        let mut out = Vec::new();
        let stream = Id::new(self.id).ok_or(Build::Stream(self.id))?;
        Continuation::new(stream, chain, self.bytes)
            .ok_or(Build::Continuation {
                stream,
                bytes: self.bytes.len(),
            })?
            .encode(&mut out)
            .map_err(Build::Encode)?;
        Ok(out)
    }
    pub fn try_data(self, boundary: Boundary) -> Result<Vec<u8>, Build> {
        let mut out = Vec::new();
        let stream = Id::new(self.id).ok_or(Build::Stream(self.id))?;
        Data::new(stream, boundary, self.bytes)
            .ok_or(Build::Data {
                stream,
                bytes: self.bytes.len(),
            })?
            .encode(&mut out)
            .map_err(Build::Encode)?;
        Ok(out)
    }
    pub fn try_padded(self, boundary: Boundary, padding: u8) -> Result<Vec<u8>, Build> {
        let mut out = Vec::new();
        let flags = match boundary {
            Boundary::More => Flags::PADDED,
            Boundary::End => Flags::PADDED | Flags::END_STREAM,
        };
        let length = self
            .bytes
            .len()
            .checked_add(1)
            .and_then(|bytes| bytes.checked_add(padding as usize))
            .ok_or(Build::Length {
                bytes: self.bytes.len(),
                padding,
            })?;
        out.extend_from_slice(
            &Header {
                length: Length::from_usize(length).ok_or(Build::Length {
                    bytes: self.bytes.len(),
                    padding,
                })?,
                kind: Type::Data,
                flags: Flags(flags),
                stream_id: Id::new(self.id).ok_or(Build::Stream(self.id))?,
            }
            .wire_bytes(),
        );
        out.push(padding);
        out.extend_from_slice(self.bytes);
        out.resize(out.len() + padding as usize, 0);
        Ok(out)
    }
    pub fn try_push(self, promised: u32, chain: frame::Block) -> Result<Vec<u8>, Build> {
        let mut out = Vec::new();
        let stream = Id::new(self.id).ok_or(Build::Stream(self.id))?;
        let promised = Id::new(promised).ok_or(Build::Stream(promised))?;
        PushPromise::new(stream, promised, chain, self.bytes)
            .ok_or(Build::Push {
                stream,
                promised,
                bytes: self.bytes.len(),
            })?
            .encode(&mut out)
            .map_err(Build::Encode)?;
        Ok(out)
    }
}

pub struct Wire<'a> {
    bytes: &'a [u8],
}

impl<'a> Wire<'a> {
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }
    pub fn try_reset(self) -> Result<Option<(Id, ErrorCode)>, ParseError> {
        let mut out = self.bytes;
        while !out.is_empty() {
            let (frame, consumed) = Payload::parse(out)?;
            if let Payload::RstStream(reset) = frame {
                return Ok(Some((reset.stream_id(), reset.error())));
            }
            out = &out[consumed..];
        }
        Ok(None)
    }
    #[track_caller]
    pub fn assert_reset(self, id: Id, error: ErrorCode) {
        assert_eq!(self.try_reset(), Ok(Some((id, error))));
    }

    pub fn try_window(self) -> Result<Option<u32>, ParseError> {
        let mut out = self.bytes;
        while !out.is_empty() {
            let (frame, consumed) = Payload::parse(out)?;
            if let Payload::WindowUpdate(update) = frame
                && update.stream_id == Id::CONNECTION
            {
                return Ok(Some(update.increment.get()));
            }
            out = &out[consumed..];
        }
        Ok(None)
    }
}
