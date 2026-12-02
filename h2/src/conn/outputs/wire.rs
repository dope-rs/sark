use o3::buffer::{
    pool, storage,
    write::{self, Sink as _, consume},
};

use crate::{
    frame,
    frame::{layout, numbers},
    stream,
};

/// Bounded HPACK-to-frame writer backed by one fixed pool slot.
pub(super) struct Wire {
    bytes: storage::NonEmpty<pool::Span>,
    max_frame: numbers::Limit,
    continuation: [u8; frame::HEADER_LEN],
    frame_len: usize,
}

/// One complete framed header block.
pub(super) struct Block(storage::NonEmpty<pool::Span>);

impl Wire {
    pub(super) fn new(
        bytes: pool::Span,
        max: numbers::Limit,
        target: stream::raw::Marked,
    ) -> Result<Self, consume::Error> {
        let mut header = layout::Header {
            length: max.take(max.into_usize()),
            kind: numbers::Type::Headers,
            flags: numbers::Flags(u8::from(target.marked()) * numbers::Flags::END_STREAM),
            stream_id: target.key().id(),
        }
        .wire_bytes();
        let bytes = storage::NonEmpty::<pool::Span>::try_append(bytes, &header)?;
        header[3] = numbers::Type::Continuation as u8;
        header[4] = 0;
        Ok(Self {
            bytes,
            max_frame: max,
            continuation: header,
            frame_len: 0,
        })
    }

    fn append(
        output: &mut write::raw::Spare<'_>,
        frame_len: &mut usize,
        max: usize,
        continuation: &[u8; frame::HEADER_LEN],
        mut rest: &[u8],
    ) -> Result<(), consume::Error> {
        while !rest.is_empty() {
            if *frame_len == max {
                output.write_slice(continuation)?;
                *frame_len = 0;
            }
            let take = rest.len().min(max - *frame_len);
            output.write_slice(&rest[..take])?;
            *frame_len += take;
            rest = &rest[take..];
        }
        Ok(())
    }

    pub(super) fn finish(mut self) -> Block {
        let end = self.bytes.as_inner().len() - self.frame_len;
        // SAFETY: each frame starts with its header; completed writes publish
        // the span length and frame_len together.
        let last = unsafe { (&mut *self.bytes).get_unchecked_mut(end - frame::HEADER_LEN..end) };
        last[..3].copy_from_slice(&self.max_frame.take(self.frame_len).wire_bytes());
        last[4] |= numbers::Flags::END_HEADERS;
        Block(self.bytes)
    }
}

impl write::Sink for Wire {
    type Error = consume::Error;

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Self::Error> {
        let mut frame_len = self.frame_len;
        let mut output = write::raw::Spare::from(&mut self.bytes);
        Self::append(
            &mut output,
            &mut frame_len,
            self.max_frame.into_usize(),
            &self.continuation,
            bytes,
        )?;
        write::Commit::commit(output);
        self.frame_len = frame_len;
        Ok(())
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Self::Error> {
        let max = self.max_frame.into_usize();
        let mut frame_len = self.frame_len;
        let mut output = write::raw::Spare::from(&mut self.bytes);
        for bytes in slices {
            Self::append(&mut output, &mut frame_len, max, &self.continuation, bytes)?;
        }
        write::Commit::commit(output);
        self.frame_len = frame_len;
        Ok(())
    }
}

impl Block {
    pub(super) fn len(&self) -> core::num::NonZero<usize> {
        self.0.len()
    }

    pub(super) fn into_shared(self) -> storage::NonEmpty<storage::Shared> {
        self.0.into()
    }
}

impl AsRef<[u8]> for Block {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

const _: () = assert!(core::mem::size_of::<Block>() == core::mem::size_of::<pool::Span>());
