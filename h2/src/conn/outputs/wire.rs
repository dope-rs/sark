use core::{num::NonZero, slice};
use o3::buffer::{
    pool, storage,
    write::{self, Sink as _, consume},
};
use sark_core::manifold::stream::Boundary;

use crate::{
    conn, frame,
    frame::{layout, numbers},
    stream,
};

pub(in crate::conn) struct Frames {
    max: numbers::Limit,
    pub(super) first: [u8; frame::HEADER_LEN],
}

pub(crate) struct Wire<'a> {
    bytes: write::raw::Spare<'a>,
    max: usize,
    next: [u8; frame::HEADER_LEN],
    used: usize,
}

pub(in crate::conn) enum Block {
    Tail(NonZero<u32>, conn::InlineData),
    Held(storage::NonEmpty<pool::Span>),
}

impl Frames {
    pub(in crate::conn) fn new(max: numbers::Limit, id: stream::Id, boundary: Boundary) -> Self {
        let first = layout::Header {
            length: max.length(),
            kind: numbers::Type::Headers,
            flags: numbers::Flags(u8::from(boundary == Boundary::End) * numbers::Flags::END_STREAM),
            stream_id: id,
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
}

impl Wire<'_> {
    /// Commits the block and returns the admitted final frame length.
    pub(super) fn finish(self) -> u32 {
        write::Commit::commit(self.bytes);
        self.used as u32
    }

    pub(crate) fn write_octets(
        &mut self,
        prefix: &[u8],
        value: &[u8],
    ) -> Result<(), consume::Error> {
        if self
            .bytes
            .try_write([prefix, value], self.max - self.used)
            .is_ok()
        {
            self.used += prefix.len() + value.len();
            return Ok(());
        }

        prefix
            .iter()
            .chain(value)
            .try_for_each(|&byte| self.write_byte(byte))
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

    fn write_byte(&mut self, byte: u8) -> Result<(), Self::Error> {
        if self.used == self.max {
            return self.write_slice(slice::from_ref(&byte));
        }
        self.bytes.write_byte(byte)?;
        self.used += 1;
        Ok(())
    }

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
