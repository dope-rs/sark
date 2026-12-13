//! Accepted backing-storage contracts for parsed JSON.

use std::ops;

use o3::{
    alloc::Global,
    buffer::{
        storage,
        write::{Commit, Sink as _, SpareExt as _},
    },
};

pub(super) mod atom;
pub(super) mod outputs;
pub(super) mod string;

use crate::json::{
    Backing, Bytes, Error, Plain, Raw, Result, Text, bytes::sealed, input, parsing::Depth,
};

#[doc(hidden)]
pub trait Source: Copy + sealed::Source {
    type Frame: Backing;
    type Slice: Backing;

    fn input(&self) -> &[u8];
    fn get_frame(self, range: ops::Range<usize>) -> Result<Self::Frame>;
    fn get_slice(self, range: ops::Range<usize>) -> Result<Self::Slice>;
    fn decode_frame(span: input::StringSpan<'_>) -> Result<Self::Frame>;

    fn frame(self, idx: &mut usize) -> Result<Text<Self::Frame>> {
        let span = input::Input::string_span(self.input(), idx)?;
        let frame = if span.escaped {
            Self::decode_frame(span)
        } else {
            self.get_frame(span.start..span.end)
        };
        frame.map(Text::admitted)
    }

    fn frame_plain(self, idx: &mut usize) -> Result<Plain<Self::Slice>> {
        let span = input::Input::string_span(self.input(), idx)?;
        if span.escaped {
            return Err(Error::Invalid);
        }
        self.get_slice(span.start..span.end).map(Plain::admitted)
    }

    #[doc(hidden)]
    fn raw_depth(self, idx: &mut usize, depth: Depth) -> Result<Raw<Self::Slice>> {
        let input = self.input();
        input::Input::ws(input, idx);
        let start = *idx;
        input::Input::skip_depth(input, idx, depth)?;
        self.get_slice(start..*idx).map(Raw::admitted)
    }
}

impl<'req> Source for &'req [u8] {
    type Frame = Bytes<'req>;
    type Slice = &'req [u8];

    fn input(&self) -> &[u8] {
        self
    }

    fn get_frame(self, range: ops::Range<usize>) -> Result<Self::Frame> {
        self.get_slice(range).map(Bytes::borrowed)
    }

    fn get_slice(self, range: ops::Range<usize>) -> Result<Self::Slice> {
        self.get(range).ok_or(Error::Invalid)
    }

    fn decode_frame(span: input::StringSpan<'_>) -> Result<Self::Frame> {
        let mut decoded = Global
            .try_vec(span.decoded_len)
            .map_err(Error::Allocation)?;
        decoded.extend(outputs::Decoder::new(span.content));
        Ok(Bytes::owned(decoded))
    }
}

impl Source for &storage::Shared {
    type Frame = storage::Shared;
    type Slice = storage::Shared;

    fn input(&self) -> &[u8] {
        self.as_ref()
    }

    fn get_frame(self, range: ops::Range<usize>) -> Result<Self::Frame> {
        self.try_get(range)
            .map_err(Error::Retain)?
            .ok_or(Error::Invalid)
    }

    fn get_slice(self, range: ops::Range<usize>) -> Result<Self::Slice> {
        self.get_frame(range)
    }

    fn decode_frame(span: input::StringSpan<'_>) -> Result<Self::Frame> {
        let mut decoded = storage::Owned::try_with(span.decoded_len).map_err(Error::from)?;
        let mut out = decoded.spare();
        for byte in outputs::Decoder::new(span.content) {
            out.write_byte(byte)
                .map_err(|error| Error::from(storage::AllocError::Capacity(error)))?;
        }
        Commit::commit(out);
        let decoded = storage::Exact::try_from(decoded).map_err(Error::OutputLength)?;
        Ok(decoded.into_shared())
    }
}
