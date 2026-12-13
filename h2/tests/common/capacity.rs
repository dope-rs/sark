use std::num::NonZero;

use o3::alloc;
use sark_core::manifold::stream::Boundary;
use sark_core::{
    http::{
        field::{
            self,
            metadata::{
                block::{Plan, Response},
                map::record::Entry,
            },
        },
        preface::CLIENT,
    },
    literal,
};
use sark_h2::{
    conn::{
        self, config,
        config::{Config, capacity},
        machine::Connection,
    },
    frame::{
        self, Block,
        layout::{Header, Headers},
        numbers::{ParseError, Type},
        payload::Continuation,
    },
    hpack::encode::{self, Encoder},
    stream::Id,
};

use crate::common::{headers::entry, hpack, protocol::Session};

pub const POST: [field::Entry<'static>; 4] = [
    literal!(entry(b":method", b"POST")),
    literal!(entry(b":scheme", b"http")),
    literal!(entry(b":path", b"/")),
    literal!(entry(b":authority", b"localhost")),
];

pub struct Upload {
    config: Config,
}

impl Upload {
    pub const fn new(config: Config) -> Self {
        Self { config }
    }

    pub fn with_payload(plan: capacity::Payload) -> Self {
        Self::new(Config {
            payload_capacity: plan,
            ..Config::default()
        })
    }

    pub fn try_connect<'d>(
        self,
    ) -> Result<(Connection<'d, Response>, Connection<'d, Plan>, Id), Build> {
        let mut client = Connection::<Response>::try_new().map_err(Build::Config)?;
        let id = client
            .egress()
            .request(POST, Boundary::More)
            .map_err(Build::Connection)?;
        let mut server = Connection::<Plan>::with_config(self.config).map_err(Build::Config)?;
        let outbound = client.protocol().output().0;
        let settings = Header::parse(&outbound[CLIENT.len()..]).map_err(Build::Parse)?;
        let head_end = CLIENT.len() + frame::HEADER_LEN + settings.length.into_usize();
        let _ = server
            .ingress()
            .ingest(&outbound[..head_end])
            .map_err(Build::Connection)?;
        Session::new(&mut server)
            .try_drain()
            .map_err(Build::Connection)?;
        server.consume(usize::MAX);
        let _ = server
            .ingress()
            .ingest(&outbound[head_end..])
            .map_err(Build::Connection)?;
        Session::new(&mut server)
            .try_drain()
            .map_err(Build::Connection)?;
        server.consume(usize::MAX);
        client.consume(usize::MAX);
        Ok((client, server, id))
    }
}

pub struct Wire<'a> {
    bytes: &'a [u8],
}

impl<'a> Wire<'a> {
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    pub fn try_count(self, kind: Type) -> Result<usize, ParseError> {
        let mut bytes = self.bytes;
        let mut count = 0;
        while !bytes.is_empty() {
            let header = Header::parse(bytes)?;
            count += usize::from(header.kind == kind);
            let required = frame::HEADER_LEN + header.length.into_usize();
            bytes = bytes.get(required..).ok_or(ParseError::Need {
                actual: bytes.len(),
                required,
            })?;
        }
        Ok(count)
    }
}

pub struct Fields<'a> {
    id: Id,
    headers: &'a [Entry<'a>],
}

impl<'a> Fields<'a> {
    pub const fn new(id: Id, headers: &'a [Entry<'a>]) -> Self {
        Self { id, headers }
    }

    pub fn try_encode(self, encoder: &mut Encoder) -> Result<Vec<u8>, Build> {
        self.try_headers(encoder, Boundary::End)
    }

    pub fn try_headers(self, encoder: &mut Encoder, boundary: Boundary) -> Result<Vec<u8>, Build> {
        let block = hpack::Fields::new(self.headers)
            .try_with(encoder)
            .map_err(Build::Table)?;
        let mut frame = Vec::new();
        Headers::new(self.id, boundary, Block::End, None, &block)
            .map_err(Build::Parse)?
            .encode(&mut frame)
            .map_err(Build::Encode)?;
        Ok(frame)
    }
}

pub struct Fragments<'a> {
    id: Id,
    boundary: Boundary,
    block: &'a [u8],
}

impl<'a> Fragments<'a> {
    pub const fn new(id: Id, boundary: Boundary, block: &'a [u8]) -> Self {
        Self {
            id,
            boundary,
            block,
        }
    }

    pub fn try_split(self, chunk: NonZero<usize>) -> Result<Vec<Vec<u8>>, Build> {
        let Self {
            id,
            boundary,
            block,
        } = self;
        if block.is_empty() {
            return Err(Build::Empty);
        }
        let chunk = chunk.get();
        let end = chunk.min(block.len());
        let mut frames = Vec::new();
        let mut first = Vec::new();
        let chain = if end == block.len() {
            Block::End
        } else {
            Block::More
        };
        Headers::new(id, boundary, chain, None, &block[..end])
            .map_err(Build::Parse)?
            .encode(&mut first)
            .map_err(Build::Encode)?;
        frames.push(first);
        let mut start = end;
        while start < block.len() {
            let end = start + chunk.min(block.len() - start);
            let mut next = Vec::new();
            let chain = if end == block.len() {
                Block::End
            } else {
                Block::More
            };
            Continuation::new(id, chain, &block[start..end])
                .ok_or(Build::Continuation {
                    id,
                    bytes: end - start,
                })?
                .encode(&mut next)
                .map_err(Build::Encode)?;
            frames.push(next);
            start = end;
        }
        Ok(frames)
    }
}

#[derive(Debug)]
pub enum Build {
    Config(config::Error),
    Connection(conn::Error),
    Parse(ParseError),
    Table(encode::Error),
    Encode(alloc::Error),
    Empty,
    Continuation { id: Id, bytes: usize },
}

pub const RESPONSE_OK: [field::Entry<'static>; 1] = [literal!(entry(b":status", b"200"))];
pub const RETAINED_BODY: [u8; 4096] = [b'x'; 4096];
