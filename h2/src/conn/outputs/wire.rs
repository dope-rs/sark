use o3::buffer::{
    pool, storage,
    write::{self, SpareExt as _, consume},
};
use sark_core::manifold::stream::Boundary;

use crate::{
    frame,
    frame::{layout, numbers},
    stream,
};

/// Bounded HPACK-to-frame writer backed by one fixed pool slot.
pub(super) struct Wire {
    bytes: pool::Span,
    max_frame: numbers::Limit,
    continuation: [u8; frame::HEADER_LEN],
    frame_len: usize,
}

/// One complete framed header block.
pub(super) struct Block(pool::Span);

impl Wire {
    pub(super) fn new(
        mut bytes: pool::Span,
        max: numbers::Limit,
        target: stream::raw::Marked,
    ) -> Result<Self, consume::Error> {
        let mut header = layout::Header {
            length: max.take(max.into_usize()),
            kind: numbers::Type::Headers,
            flags: numbers::Flags(
                u8::from(matches!(target.boundary(), Boundary::End)) * numbers::Flags::END_STREAM,
            ),
            stream_id: target.key().id(),
        }
        .wire_bytes();
        bytes.try_append(&header)?.commit();
        header[3] = numbers::Type::Continuation as u8;
        header[4] = 0;
        Ok(Self {
            bytes,
            max_frame: max,
            continuation: header,
            frame_len: 0,
        })
    }

    pub(super) fn finish(mut self) -> Block {
        let end = self.bytes.len() - self.frame_len;
        // SAFETY: each frame starts with its header; completed writes publish
        // the span length and frame_len together.
        let last = unsafe {
            self.bytes
                .as_mut_slice()
                .get_unchecked_mut(end - frame::HEADER_LEN..end)
        };
        last[..3].copy_from_slice(&self.max_frame.take(self.frame_len).wire_bytes());
        last[4] |= numbers::Flags::END_HEADERS;
        Block(self.bytes)
    }
}

impl write::Sink for Wire {
    type Error = consume::Error;

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Self::Error> {
        let max = self.max_frame.into_usize();
        let mut frame_len = self.frame_len;
        let mut output = self.bytes.spare();
        for mut rest in slices {
            while !rest.is_empty() {
                if frame_len == max {
                    output.write_slice(&self.continuation)?;
                    frame_len = 0;
                }
                let take = rest.len().min(max - frame_len);
                output.write_slice(&rest[..take])?;
                frame_len += take;
                rest = &rest[take..];
            }
        }
        output.commit();
        self.frame_len = frame_len;
        Ok(())
    }
}

impl Block {
    pub(super) fn into_shared(self) -> storage::Shared {
        self.0.freeze().into_shared()
    }
}

impl AsRef<[u8]> for Block {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

const _: () = assert!(core::mem::size_of::<Block>() == core::mem::size_of::<pool::Span>());
