use core::num::NonZero;
use o3::buffer::{
    pool, storage,
    write::{self, Sink as _, consume},
};

use crate::{
    frame,
    frame::{layout, numbers},
    stream,
};

pub(super) struct Frames {
    max: numbers::Limit,
    pub(super) first: [u8; frame::HEADER_LEN],
}

pub(super) struct Wire<'a> {
    bytes: write::raw::Spare<'a>,
    max: usize,
    next: [u8; frame::HEADER_LEN],
    used: usize,
}

pub(super) enum Block {
    Tail(NonZero<u32>),
    Held(storage::NonEmpty<pool::Span>),
}

impl Frames {
    pub(super) fn new(max: numbers::Limit, target: stream::raw::Marked) -> Self {
        let first = layout::Header {
            length: max.take(max.into_usize()),
            kind: numbers::Type::Headers,
            flags: numbers::Flags(u8::from(target.marked()) * numbers::Flags::END_STREAM),
            stream_id: target.key().id(),
        }
        .wire_bytes();
        Self { max, first }
    }

    pub(super) fn wire<'a>(&self, bytes: write::raw::Spare<'a>) -> Wire<'a> {
        let mut next = self.first;
        next[3] = numbers::Type::Continuation as u8;
        next[4] = 0;
        Wire {
            bytes,
            max: self.max.into_usize(),
            next,
            used: 0,
        }
    }

    /// # Safety
    /// These bytes contain the first header and the committed wire that returned `used`.
    pub(super) unsafe fn finish(&self, bytes: &mut [u8], used: usize) {
        let end = bytes.len() - used;
        // SAFETY: the first frame and each continuation have a header before their committed payload.
        let last = unsafe { bytes.get_unchecked_mut(end - frame::HEADER_LEN..end) };
        last[..3].copy_from_slice(&self.max.take(used).wire_bytes());
        last[4] |= numbers::Flags::END_HEADERS;
    }
}

impl Wire<'_> {
    pub(super) fn finish(self) -> usize {
        write::Commit::commit(self.bytes);
        self.used
    }

    fn append(
        output: &mut write::raw::Spare<'_>,
        used: &mut usize,
        max: usize,
        next: &[u8; frame::HEADER_LEN],
        mut rest: &[u8],
    ) -> Result<(), consume::Error> {
        while !rest.is_empty() {
            if *used == max {
                output.write_slice(next)?;
                *used = 0;
            }
            let take = rest.len().min(max - *used);
            output.write_slice(&rest[..take])?;
            *used += take;
            rest = &rest[take..];
        }
        Ok(())
    }
}

impl write::Sink for Wire<'_> {
    type Error = consume::Error;

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Self::Error> {
        let mut used = self.used;
        let mut output = write::SpareExt::spare(&mut self.bytes);
        Self::append(&mut output, &mut used, self.max, &self.next, bytes)?;
        write::Commit::commit(output);
        self.used = used;
        Ok(())
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Self::Error> {
        let max = self.max;
        let mut used = self.used;
        let mut output = write::SpareExt::spare(&mut self.bytes);
        for bytes in slices {
            Self::append(&mut output, &mut used, max, &self.next, bytes)?;
        }
        write::Commit::commit(output);
        self.used = used;
        Ok(())
    }
}

const _: () = assert!(size_of::<Block>() == size_of::<pool::Span>());
