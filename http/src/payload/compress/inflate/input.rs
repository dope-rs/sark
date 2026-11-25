use std::{borrow::BorrowMut, marker::PhantomData, num::NonZero, slice};

use dope_core::driver::schedule::clock;
use miniz_oxide::inflate::{
    TINFLStatus,
    core::{DecompressorOxide, decompress, inflate_flags},
};

use crate::{
    field::scan,
    payload::{
        compress::inflate::{Checked, Count, Error, HeaderFault, Part, checked::STEP},
        crc32::Hasher,
    },
};

const FLAG_HEADER_CRC: u8 = 0x02;
const FLAG_EXTRA: u8 = 0x04;
const FLAG_NAME: u8 = 0x08;
const FLAG_COMMENT: u8 = 0x10;
const FLAG_RESERVED: u8 = 0xe0;

pub(super) struct Chunk<'a, S> {
    source: S,
    len: NonZero<usize>,
    bytes: PhantomData<&'a [u8]>,
}

impl<'a, S: BorrowMut<Cursor<'a>>> Chunk<'a, S> {
    pub(super) fn next<const N: usize, E: Copy>(
        mut source: S,
        segments: &mut impl Iterator<Item = &'a [u8]>,
        checks: &[clock::Check<'_, E>; N],
    ) -> Result<Step<'a, S>, Checked<Error, E>> {
        let cursor = source.borrow_mut();
        let len = loop {
            if let Some(len) = NonZero::new(cursor.current.len()) {
                break len;
            }
            for check in checks {
                check.check().map_err(Checked::Check)?;
            }
            cursor.current = match segments.next() {
                Some(current) => current,
                None => return Ok(Step::End(End(cursor.consumed))),
            };
        };
        let len = if N != 0 {
            len.min(NonZero::<usize>::MIN.saturating_add(STEP - 1))
        } else {
            len
        };
        Ok(Step::Chunk(Self {
            source,
            len,
            bytes: PhantomData,
        }))
    }

    fn bytes(&self) -> &'a [u8] {
        // SAFETY: chunk admission retains this input and its nonempty bounded prefix.
        unsafe { self.source.borrow().current.get_unchecked(..self.len.get()) }
    }

    pub(super) fn first(&self) -> u8 {
        // SAFETY: this chunk retains at least one byte of its original input.
        unsafe { *self.source.borrow().current.get_unchecked(0) }
    }

    pub(super) fn into_source(self) -> S {
        self.source
    }

    fn consume(mut self, len: usize) -> S {
        let cursor = self.source.borrow_mut();
        // SAFETY: only this chunk's checked read count, nonempty byte,
        // bounded prefix, and bounded search can consume its retained input.
        cursor.current = unsafe { cursor.current.get_unchecked(len..) };
        cursor.consumed = cursor.consumed.add(len);
        self.source
    }

    fn byte(self) -> u8 {
        let byte = self.first();
        self.consume(1);
        byte
    }

    fn prefix(self, limit: usize) -> &'a [u8] {
        let len = limit.min(self.len.get());
        // SAFETY: len is bounded by this retained chunk's admitted prefix.
        let bytes = unsafe { self.source.borrow().current.get_unchecked(..len) };
        self.consume(len);
        bytes
    }

    fn zero(self) -> (&'a [u8], bool) {
        let (bytes, ended) = match scan::Match::find(0, self.bytes()) {
            Some(found) => (found.through(), true),
            None => (self.bytes(), false),
        };
        self.consume(bytes.len());
        (bytes, ended)
    }
}

impl<'a> Chunk<'a, Cursor<'a>> {
    pub(super) fn inflate<const N: usize>(
        self,
        decoder: &mut DecompressorOxide,
        output: &mut [u8],
        written: usize,
    ) -> (Cursor<'a>, TINFLStatus, usize, usize) {
        let length = if N != 0 {
            written.saturating_add(STEP).min(output.len())
        } else {
            output.len()
        };
        let output = &mut output[..length];
        let space = output.len() - written;
        let flags = inflate_flags::TINFL_FLAG_HAS_MORE_INPUT
            | inflate_flags::TINFL_FLAG_USING_NON_WRAPPING_OUTPUT_BUF;
        let (status, read, wrote) = decompress(decoder, self.bytes(), output, written, flags);
        let (status, read, wrote) = if read > self.len.get() || wrote > space {
            (TINFLStatus::Failed, 0, 0)
        } else {
            (status, read, wrote)
        };
        (self.consume(read), status, read, wrote)
    }
}

/// The current source and offset, moved without the segment iterator.
pub(super) struct Cursor<'a> {
    current: &'a [u8],
    pub(super) consumed: Count,
}

pub(super) enum Step<'a, S> {
    Chunk(Chunk<'a, S>),
    End(End),
}

pub(super) struct End(Count);

impl End {
    pub(super) fn error(self, part: Part) -> Error {
        Error::Eof {
            part,
            offset: self.0,
        }
    }
}

impl<'a> Cursor<'a> {
    pub(super) fn new(current: &'a [u8]) -> Self {
        Self {
            current,
            consumed: Count::ZERO,
        }
    }

    fn byte<const N: usize, E: Copy>(
        &mut self,
        segments: &mut impl Iterator<Item = &'a [u8]>,
        part: Part,
        checks: &[clock::Check<'_, E>; N],
    ) -> Result<u8, Checked<Error, E>> {
        let chunk = match Chunk::next::<N, E>(self, segments, checks)? {
            Step::Chunk(chunk) => chunk,
            Step::End(end) => return Err(end.error(part).into()),
        };
        Ok(chunk.byte())
    }

    fn header_byte<const N: usize, E: Copy, const H: usize>(
        &mut self,
        segments: &mut impl Iterator<Item = &'a [u8]>,
        part: Part,
        checksum: &mut [Hasher; H],
        checks: &[clock::Check<'_, E>; N],
    ) -> Result<u8, Checked<Error, E>> {
        let byte = self.byte::<N, E>(segments, part, checks)?;
        for checksum in &mut *checksum {
            checksum.update(slice::from_ref(&byte));
        }
        Ok(byte)
    }

    fn header_bytes<const N: usize, E: Copy, const H: usize>(
        &mut self,
        segments: &mut impl Iterator<Item = &'a [u8]>,
        mut bytes: usize,
        part: Part,
        checksum: &mut [Hasher; H],
        checks: &[clock::Check<'_, E>; N],
    ) -> Result<(), Checked<Error, E>> {
        while bytes != 0 {
            for check in checks {
                check.check().map_err(Checked::Check)?;
            }
            let chunk = match Chunk::next::<N, E>(&mut *self, segments, checks)? {
                Step::Chunk(chunk) => chunk,
                Step::End(end) => return Err(end.error(part).into()),
            };
            let prefix = chunk.prefix(bytes);
            for checksum in &mut *checksum {
                checksum.update(prefix);
            }
            bytes -= prefix.len();
        }
        Ok(())
    }

    fn header_zero<const N: usize, E: Copy, const H: usize>(
        &mut self,
        segments: &mut impl Iterator<Item = &'a [u8]>,
        part: Part,
        checksum: &mut [Hasher; H],
        checks: &[clock::Check<'_, E>; N],
    ) -> Result<(), Checked<Error, E>> {
        loop {
            for check in checks {
                check.check().map_err(Checked::Check)?;
            }
            let chunk = match Chunk::next::<N, E>(&mut *self, segments, checks)? {
                Step::Chunk(chunk) => chunk,
                Step::End(end) => return Err(end.error(part).into()),
            };
            let (prefix, ended) = chunk.zero();
            for checksum in &mut *checksum {
                checksum.update(prefix);
            }
            if ended {
                return Ok(());
            }
        }
    }

    pub(super) fn u32<const N: usize, E: Copy>(
        &mut self,
        segments: &mut impl Iterator<Item = &'a [u8]>,
        part: Part,
        checks: &[clock::Check<'_, E>; N],
    ) -> Result<u32, Checked<Error, E>> {
        let mut bytes = [0; 4];
        for byte in &mut bytes {
            *byte = self.byte::<N, E>(segments, part, checks)?;
        }
        Ok(u32::from_le_bytes(bytes))
    }

    pub(super) fn remaining<const N: usize, E: Copy>(
        &mut self,
        segments: &mut impl Iterator<Item = &'a [u8]>,
        checks: &[clock::Check<'_, E>; N],
    ) -> Result<Count, E> {
        let mut bytes = Count::Exact(self.current.len());
        for segment in segments {
            for check in checks {
                check.check()?;
            }
            bytes = bytes.add(segment.len());
        }
        Ok(bytes)
    }
}

impl<'a> Cursor<'a> {
    pub(super) fn header<const N: usize, E: Copy>(
        &mut self,
        segments: &mut impl Iterator<Item = &'a [u8]>,
        checksum: Option<&Hasher>,
        checks: &[clock::Check<'_, E>; N],
    ) -> Result<(), Checked<Error, E>> {
        let offset = self.consumed;
        let first = self.byte::<N, E>(segments, Part::Header, checks)?;
        let second = self.byte::<N, E>(segments, Part::Header, checks)?;
        let method = self.byte::<N, E>(segments, Part::Header, checks)?;
        let flags = self.byte::<N, E>(segments, Part::Header, checks)?;
        let head_4 = self.byte::<N, E>(segments, Part::Header, checks)?;
        let head_5 = self.byte::<N, E>(segments, Part::Header, checks)?;
        let head_6 = self.byte::<N, E>(segments, Part::Header, checks)?;
        let head_7 = self.byte::<N, E>(segments, Part::Header, checks)?;
        let head_8 = self.byte::<N, E>(segments, Part::Header, checks)?;
        let head_9 = self.byte::<N, E>(segments, Part::Header, checks)?;

        if [first, second] != [0x1f, 0x8b] {
            return Err(Error::Header {
                offset,
                cause: HeaderFault::Magic {
                    actual: [first, second],
                },
            }
            .into());
        }
        if method != 8 {
            return Err(Error::Header {
                offset: offset.add(2),
                cause: HeaderFault::Method { actual: method },
            }
            .into());
        }

        if flags & FLAG_RESERVED != 0 {
            return Err(Error::Header {
                offset: offset.add(3),
                cause: HeaderFault::Flags { actual: flags },
            }
            .into());
        }
        if flags & FLAG_HEADER_CRC == 0 {
            return self.header_tail::<N, E, 0>(segments, flags, [], checks);
        }
        let mut checksum = match checksum {
            Some(checksum) => checksum.clone(),
            None => Hasher::default(),
        };
        checksum.update(&[
            first, second, method, flags, head_4, head_5, head_6, head_7, head_8, head_9,
        ]);
        self.header_tail::<N, E, 1>(
            segments,
            flags,
            std::array::from_mut(&mut checksum),
            checks,
        )?;
        let offset = self.consumed;
        let low = self.byte::<N, E>(segments, Part::HeaderChecksum, checks)?;
        let high = self.byte::<N, E>(segments, Part::HeaderChecksum, checks)?;
        let expected = u16::from_le_bytes([low, high]);
        let actual = (checksum.finalize() & u32::from(u16::MAX)) as u16;
        if actual != expected {
            return Err(Error::Header {
                offset,
                cause: HeaderFault::Checksum { expected, actual },
            }
            .into());
        }
        Ok(())
    }

    fn header_tail<const N: usize, E: Copy, const H: usize>(
        &mut self,
        segments: &mut impl Iterator<Item = &'a [u8]>,
        flags: u8,
        mut checksum: impl BorrowMut<[Hasher; H]>,
        checks: &[clock::Check<'_, E>; N],
    ) -> Result<(), Checked<Error, E>> {
        let checksum = checksum.borrow_mut();
        if flags & FLAG_EXTRA != 0 {
            let low = self.header_byte::<N, E, H>(segments, Part::Extra, checksum, checks)?;
            let high = self.header_byte::<N, E, H>(segments, Part::Extra, checksum, checks)?;
            self.header_bytes::<N, E, H>(
                segments,
                usize::from(u16::from_le_bytes([low, high])),
                Part::Extra,
                checksum,
                checks,
            )?;
        }
        if flags & FLAG_NAME != 0 {
            self.header_zero::<N, E, H>(segments, Part::Name, checksum, checks)?;
        }
        if flags & FLAG_COMMENT != 0 {
            self.header_zero::<N, E, H>(segments, Part::Comment, checksum, checks)?;
        }
        Ok(())
    }
}
