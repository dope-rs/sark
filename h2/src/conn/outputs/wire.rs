use core::slice;
use o3::buffer::write::{self, Sink as _, consume};
use sark_core::manifold::stream::Boundary;

use crate::{
    frame,
    frame::{layout, numbers},
    stream,
};

pub(in crate::conn) struct Frames {
    max: numbers::Limit,
    first: [u8; frame::HEADER_LEN],
}

pub(crate) struct Wire<'a> {
    bytes: write::raw::Spare<'a>,
    max: usize,
    next: [u8; frame::HEADER_LEN],
    used: usize,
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

    pub(super) fn wire<'a>(
        &self,
        mut bytes: write::raw::Spare<'a>,
    ) -> Result<Wire<'a>, consume::Error> {
        bytes.write_slice(&self.first)?;
        let mut next = self.first;
        next[3] = numbers::Type::Continuation as u8;
        next[4] = 0;
        Ok(Wire {
            bytes,
            max: self.max.into_usize(),
            next,
            used: 0,
        })
    }
}

impl<'a> Wire<'a> {
    pub(super) fn finish(mut self) -> write::raw::Spare<'a> {
        let end = self.bytes.len() - self.used;
        let last = &mut self.bytes.as_mut_slice()[end - frame::HEADER_LEN..end];
        last[..3].copy_from_slice(&numbers::low24(self.used as u32));
        last[4] |= numbers::Flags::END_HEADERS;
        self.bytes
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
