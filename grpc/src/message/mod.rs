use std::mem;

use o3::buffer::{
    pool, pool::owners, segments::{self, Source, source}, write::consume,
};
use prost::bytes::Buf;
use sark_core::manifold::stream;

use crate::Reason;

mod deframer;

pub use deframer::Deframer;

/// Number of wire bytes preceding every gRPC message payload.
pub const HEADER_LEN: usize = 5;

#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub struct Plain;

#[derive(Clone, Copy, Default, Eq, PartialEq)]
#[repr(u8)]
pub enum Compression {
    #[default]
    Plain,
    Compressed,
}

const _: () = assert!(mem::size_of::<Compression>() == mem::size_of::<bool>());
const _: () = assert!(mem::align_of::<Compression>() == mem::align_of::<bool>());

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Wire {
    compression: Compression,
}

pub struct Frame<'d, S = Plain> {
    pub payload: Source<'d>,
    state: S,
}

impl<S: PartialEq> PartialEq for Frame<'_, S> {
    fn eq(&self, other: &Self) -> bool {
        self.state == other.state
            && Cursor::new(&self.payload).is_equal(&mut Cursor::new(&other.payload))
    }
}

impl<S: Eq> Eq for Frame<'_, S> {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    BadCompressionFlag(u8),
    MessageTooLarge { len: usize, max: usize },
    Incomplete,
    LengthOverflow { len: usize },
    Input(consume::Error),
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
                segments::Error::DifferentPool
                | segments::Error::Count(_)
                | segments::Error::Logical(_)
                | segments::Error::Resident(_)
                | segments::Error::Boundary(_) => crate::Code::Internal,
            },
            Self::LengthOverflow { .. } | Self::Input(_) => crate::Code::Internal,
        }
    }
}

impl<'d> Frame<'d, Wire> {
    pub fn into_plain(self) -> Result<Frame<'d>, crate::Status> {
        match self.state.compression {
            Compression::Plain => Ok(Frame {
                payload: self.payload,
                state: Plain,
            }),
            Compression::Compressed => Err(crate::Status::new(
                crate::Code::Internal,
                Reason::Compression,
            )),
        }
    }
}

impl<'d> Frame<'d> {
    pub fn from_payload(payload: Source<'d>) -> Self {
        Self { payload, state: Plain }
    }

    pub fn cursor(&self) -> Cursor<'_, 'd> {
        Cursor::new(&self.payload)
    }

    pub fn len(&self) -> usize {
        self.payload.len()
    }

    pub fn is_empty(&self) -> bool {
        self.payload.is_empty()
    }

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

#[repr(transparent)]
pub struct Cursor<'a, 'd>(source::Cursor<'a, 'd>);

impl<'a, 'd> Cursor<'a, 'd> {
    pub fn new(payload: &'a Source<'d>) -> Self {
        Self(payload.runs())
    }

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

pub struct DataChunk<'d, P = ()> {
    data: Source<'d>,
    permit: Option<P>,
}

impl<'d> From<Source<'d>> for DataChunk<'d> {
    fn from(data: Source<'d>) -> Self {
        Self { data, permit: None }
    }
}

impl<'d, P> DataChunk<'d, P> {
    pub(crate) fn new<D: stream::Payload<'d, Permit = P>>(data: D) -> Self {
        let (data, permit) = data.into_parts();
        let mut chunk = Self { data, permit: Some(permit) };
        chunk.release();
        chunk
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    fn try_copy(&mut self, mut output: &mut [u8]) -> Result<(), consume::Error> {
        let prefix = self.data.prefix::<0>(output.len())?;
        let source: &Source<'d> = prefix.as_ref();
        for bytes in source.segments() {
            if output.is_empty() {
                break;
            }
            let len = output.len().min(bytes.len());
            let (target, rest) = output.split_at_mut(len);
            target.copy_from_slice(&bytes[..len]);
            output = rest;
        }
        prefix.discard::<true>();
        self.release();
        Ok(())
    }

    fn try_move(
        &mut self,
        len: usize,
        target: &mut Source<'d>,
        pool: &source::Pool<'d>,
    ) -> Result<(), segments::Error> {
        let result = pool.try_move(&mut self.data, target, len);
        self.release();
        result
    }

    fn release(&mut self) {
        if self.data.is_empty() {
            self.permit = None;
        }
    }
}

const _: () = assert!(mem::size_of::<Error>() == mem::size_of::<segments::Error>());
const _: () = assert!(
    mem::size_of::<Frame<'static>>() == mem::size_of::<Source<'static>>()
        && mem::align_of::<Frame<'static>>() == mem::align_of::<Source<'static>>()
        && mem::size_of::<Frame<'static, Wire>>()
            <= mem::size_of::<Source<'static>>() + mem::align_of::<Source<'static>>()
);
const _: () = {
    type Permit = pool::Span<owners::Plain<pool::Width<1>>, pool::Owned, pool::Frozen>;
    assert!(mem::size_of::<DataChunk<'static, Permit>>()
        == mem::size_of::<(Source<'static>, Permit)>());
    assert!(mem::align_of::<DataChunk<'static, Permit>>()
        == mem::align_of::<(Source<'static>, Permit)>());
    assert!(mem::size_of::<Cursor<'static, 'static>>()
        == mem::size_of::<source::Cursor<'static, 'static>>());
};
