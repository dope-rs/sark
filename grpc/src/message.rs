use std::{
    convert::Infallible,
    mem::{self, align_of, size_of},
};

use o3::buffer::{segments, storage::inline};
use prost::bytes::Buf;
use sark_h2::conn::event;

use crate::Reason;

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
                segments::Error::SegmentCap(_)
                | segments::Error::ChainCap(_)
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

enum State {
    Header(inline::Bytes<HEADER_LEN>),
    Body { len: u32, mode: Compression },
    BadCompression(u8),
    TooLarge(u32),
}

impl State {
    fn from_header(bytes: &[u8; HEADER_LEN], max: usize) -> Self {
        let [flag, length @ ..] = bytes;
        let mode = match flag {
            0 => Compression::Plain,
            1 => Compression::Compressed,
            other => return Self::BadCompression(*other),
        };
        let len = u32::from_be_bytes(*length);
        if len as usize > max {
            return Self::TooLarge(len);
        }
        Self::Body { len, mode }
    }
}

pub struct Deframer<'d> {
    max_message_len: usize,
    state: State,
    bytes: segments::raw::Retained<'d, true>,
}

impl Deframer<'_> {
    pub fn new(max: usize) -> Self {
        Self {
            max_message_len: max,
            state: State::Header(inline::Bytes::new()),
            bytes: segments::raw::Retained::new(),
        }
    }

    pub fn is_idle(&self) -> bool {
        matches!(&self.state, State::Header(header) if header.is_empty())
    }

    pub(crate) fn usage(&self) -> segments::Plan {
        self.bytes.usage()
    }
}

pub(crate) struct Complete<'a, 'd> {
    deframer: &'a mut Deframer<'d>,
    len: usize,
}

impl<'a, 'd> Complete<'a, 'd> {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn take(self) -> Frame<'d> {
        let bytes = mem::take(&mut self.deframer.bytes);
        self.deframer.state = State::Header(inline::Bytes::new());
        Frame { bytes }
    }

    pub(crate) fn try_next<const N: usize>(
        deframer: &'a mut Deframer<'d>,
        mut input: [&mut event::DataPayload<'d>; N],
        pool: &segments::raw::Inbox<'d>,
    ) -> Result<Option<Result<Self, Reason>>, Error>
    where
        [(); N]: event::AtMostOne,
    {
        loop {
            match &mut deframer.state {
                State::Header(bytes) => {
                    let Some(input) = input.first_mut() else {
                        return Ok(None);
                    };
                    input.copy_prefix(bytes);
                    let Some(bytes) = bytes.as_ref().first_chunk::<HEADER_LEN>() else {
                        return Ok(None);
                    };
                    deframer.state = State::from_header(bytes, deframer.max_message_len);
                }
                State::Body { len, mode } => {
                    let len = *len as usize;
                    let left = len - deframer.bytes.len();
                    if left != 0 {
                        let Some(input) = input.first_mut() else {
                            return Ok(None);
                        };
                        let amount = input
                            .move_prefix(&mut deframer.bytes, pool, left)
                            .map_err(Error::Transfer)?;
                        if amount != left {
                            return Ok(None);
                        }
                    }
                    return Ok(Some(match mode {
                        Compression::Plain => Ok(Self { deframer, len }),
                        Compression::Compressed => Err(Reason::Compression),
                    }));
                }
                State::BadCompression(flag) => return Err(Error::BadCompressionFlag(*flag)),
                State::TooLarge(len) => {
                    return Err(Error::MessageTooLarge {
                        len: *len as usize,
                        max: deframer.max_message_len,
                    });
                }
            }
        }
    }
}
