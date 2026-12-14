use core::{iter, slice};
use o3::buffer::write::{self, Sink as _, consume};
use sark_core::manifold::stream::Boundary;

use crate::{
    frame,
    frame::{layout, numbers},
    stream,
};

pub(crate) struct Wire<'a> {
    bytes: write::raw::Spare<'a>,
    max: numbers::Limit,
    stream: stream::Id,
    used: usize,
}

impl<'a> Wire<'a> {
    pub(super) fn new(
        mut bytes: write::raw::Spare<'a>,
        max: numbers::Limit,
        stream: stream::Id,
        boundary: Boundary,
    ) -> Result<Self, consume::Error> {
        let first = layout::Header {
            length: max.length(),
            kind: numbers::Type::Headers,
            flags: numbers::Flags(u8::from(boundary == Boundary::End) * numbers::Flags::END_STREAM),
            stream_id: stream,
        };
        bytes.write_slice(&first.wire_bytes())?;
        Ok(Self {
            bytes,
            max,
            stream,
            used: 0,
        })
    }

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
        let max = self.max.into_usize();
        if self.try_inline([prefix, value]).is_ok() {
            return Ok(());
        }
        for mut rest in [prefix, value] {
            while let Some((&first, tail)) = rest.split_first() {
                let take = rest.len().min(max - self.used);
                let copied = self.bytes.write(&rest[..take]);
                if copied == 0 {
                    self.write_byte(first)?;
                    rest = tail;
                } else {
                    self.used += copied;
                    rest = &rest[copied..];
                }
            }
        }
        Ok(())
    }

    fn try_inline<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), consume::Error> {
        let start = self.bytes.len();
        self.bytes
            .try_write(slices, self.max.into_usize() - self.used)?;
        self.used += self.bytes.len() - start;
        Ok(())
    }

    fn append<'b>(
        &mut self,
        slices: impl IntoIterator<Item = &'b [u8]>,
    ) -> Result<(), consume::Error> {
        let max = self.max.into_usize();
        let mut used = self.used;
        let mut output = write::SpareExt::spare(&mut self.bytes);
        for mut bytes in slices {
            while !bytes.is_empty() {
                if used == max {
                    let next = layout::Header {
                        length: self.max.length(),
                        kind: numbers::Type::Continuation,
                        flags: numbers::Flags(0),
                        stream_id: self.stream,
                    };
                    output.write_slice(&next.wire_bytes())?;
                    used = 0;
                }
                let take = bytes.len().min(max - used);
                output.write_slice(&bytes[..take])?;
                used += take;
                bytes = &bytes[take..];
            }
        }
        write::Commit::commit(output);
        self.used = used;
        Ok(())
    }
}

impl write::Sink for Wire<'_> {
    type Error = consume::Error;

    fn write_byte(&mut self, byte: u8) -> Result<(), Self::Error> {
        if self.used == self.max.into_usize() {
            return self.write_slice(slice::from_ref(&byte));
        }
        self.bytes.write_byte(byte)?;
        self.used += 1;
        Ok(())
    }

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Self::Error> {
        if bytes.len() > self.max.into_usize() - self.used {
            return self.append(iter::once(bytes));
        }
        self.bytes.write_slice(bytes)?;
        self.used += bytes.len();
        Ok(())
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Self::Error> {
        if self.try_inline(slices).is_ok() {
            return Ok(());
        }
        self.append(slices)
    }
}
