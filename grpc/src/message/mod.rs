use std::{
    convert::Infallible,
    mem::{align_of, size_of},
};

use o3::buffer::{segments, storage::inline};
use prost::bytes::Buf;

mod sealed;

pub(crate) use sealed::complete::Complete;

pub const HEADER_LEN: usize = 5;

#[derive(Clone, Copy, Default, Eq, PartialEq)]
#[repr(u8)]
pub enum Compression {
    #[default]
    Plain,
    Compressed,
}

const _: () = assert!(size_of::<Compression>() == size_of::<bool>());
const _: () = assert!(align_of::<Compression>() == align_of::<bool>());

pub struct Frame<'d> {
    bytes: segments::raw::Retained<'d, true>,
}

impl PartialEq for Frame<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cursor().is_equal(&mut other.cursor())
    }
}

impl Eq for Frame<'_> {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    BadCompressionFlag(u8),
    MessageTooLarge { len: usize, max: usize },
    Incomplete,
    LengthOverflow { len: usize },
    Transfer(segments::Error),
}

impl Error {
    pub(crate) fn code(&self) -> crate::Code {
        match self {
            Self::BadCompressionFlag(_) | Self::Incomplete => crate::Code::Internal,
            Self::MessageTooLarge { .. } => crate::Code::ResourceExhausted,
            Self::Transfer(error) => match error {
                segments::Error::SegmentCapacity(_)
                | segments::Error::ChainCapacity(_)
                | segments::Error::Retain(_) => crate::Code::ResourceExhausted,
                segments::Error::Count(_)
                | segments::Error::Logical(_)
                | segments::Error::Resident(_)
                | segments::Error::Boundary(_) => crate::Code::Internal,
            },
            Self::LengthOverflow { .. } => crate::Code::Internal,
        }
    }
}

impl<'d> Frame<'d> {
    pub fn decode<M: prost::Message + Default>(self) -> Result<M, crate::Code> {
        M::decode(self.cursor()).map_err(|_error| crate::Code::Internal)
    }

    pub fn cursor(&self) -> Cursor<'_, 'd> {
        Cursor(self.chunks())
    }

    pub(crate) fn chunks(&self) -> segments::raw::Cursor<'_, 'd, Infallible> {
        self.bytes.chunks()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub(crate) fn usage(&self) -> segments::Plan {
        self.bytes.usage()
    }
}

impl Frame<'_> {
    pub fn try_header(mode: Compression, len: usize) -> Result<[u8; HEADER_LEN], Error> {
        if len > u32::MAX as usize {
            return Err(Error::LengthOverflow { len });
        }
        Ok(Self::header(mode, len as u32))
    }

    pub(crate) fn header(mode: Compression, len: u32) -> [u8; HEADER_LEN] {
        let bytes = len.to_be_bytes();
        let flag = match mode {
            Compression::Plain => 0,
            Compression::Compressed => 1,
        };
        [flag, bytes[0], bytes[1], bytes[2], bytes[3]]
    }
}

pub struct Cursor<'a, 'd>(segments::raw::Cursor<'a, 'd, Infallible>);

impl Cursor<'_, '_> {
    fn is_equal(&mut self, other: &mut Self) -> bool {
        if self.remaining() != other.remaining() {
            return false;
        }
        while self.remaining() != 0 {
            let left = self.chunk();
            let right = other.chunk();
            let len = left.len().min(right.len());
            if left[..len] != right[..len] {
                return false;
            }
            self.advance(len);
            other.advance(len);
        }
        true
    }
}

impl Buf for Cursor<'_, '_> {
    fn remaining(&self) -> usize {
        self.0.remaining()
    }

    fn chunk(&self) -> &[u8] {
        self.0.chunk()
    }

    fn advance(&mut self, count: usize) {
        self.0.advance(count);
    }
}

/// A complete header whose compression and length passed admission once.
#[derive(Clone, Copy)]
struct Header {
    len: u32,
    compression: Compression,
}

#[derive(Clone, Copy)]
enum Failure {
    Compression(u8),
    Length(u32),
}

impl Failure {
    fn error(self, max: usize) -> Error {
        match self {
            Self::Compression(flag) => Error::BadCompressionFlag(flag),
            Self::Length(len) => Error::MessageTooLarge {
                len: len as usize,
                max,
            },
        }
    }
}

impl Header {
    fn try_new(bytes: &[u8; HEADER_LEN], max: usize) -> Result<Self, Failure> {
        let [flag, length @ ..] = bytes;
        let mode = match flag {
            0 => Compression::Plain,
            1 => Compression::Compressed,
            other => return Err(Failure::Compression(*other)),
        };
        let len = u32::from_be_bytes(*length);
        if len as usize > max {
            return Err(Failure::Length(len));
        }
        Ok(Self {
            len,
            compression: mode,
        })
    }
}

struct Body<'d> {
    header: Header,
    bytes: segments::raw::Retained<'d, true>,
}

enum State<'d> {
    Header(inline::Bytes<HEADER_LEN>),
    Body(Body<'d>),
    Failed(Failure),
}

pub struct Deframer<'d> {
    max_message_len: usize,
    state: State<'d>,
}

impl Deframer<'_> {
    pub fn new(max: usize) -> Self {
        Self {
            max_message_len: max,
            state: State::Header(inline::Bytes::new()),
        }
    }

    pub fn is_idle(&self) -> bool {
        matches!(&self.state, State::Header(header) if header.is_empty())
    }

    pub(crate) fn usage(&self) -> segments::Plan {
        match &self.state {
            State::Body(body) => body.bytes.usage(),
            State::Header(_) | State::Failed(_) => segments::Plan {
                segments: 0,
                chains: 0,
            },
        }
    }
}
