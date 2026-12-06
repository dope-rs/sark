use std::{convert::Infallible, mem};

use dope_core::driver::schedule::clock::Check;
use miniz_oxide::inflate::TINFLStatus;
use o3::{buffer::storage, mem::credit};

use crate::{field::scan, payload::crc32::Hasher};

mod checked;
mod gzip;
pub use checked::Checked;
pub use gzip::Gzip;
const FLAG_HEADER_CRC: u8 = 0x02;
const FLAG_EXTRA: u8 = 0x04;
const FLAG_NAME: u8 = 0x08;
const FLAG_COMMENT: u8 = 0x10;
const FLAG_RESERVED: u8 = 0xe0;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Part {
    Header,
    Extra,
    Name,
    Comment,
    HeaderChecksum,
    Deflate,
    Trailer,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HeaderFault {
    Magic { actual: [u8; 2] },
    Method { actual: u8 },
    Flags { actual: u8 },
    Checksum { expected: u16, actual: u16 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Count {
    Exact(usize),
    Overflow,
}

impl Count {
    const ZERO: Self = Self::Exact(0);

    fn add(self, amount: usize) -> Self {
        match self {
            Self::Exact(current) => match current.checked_add(amount) {
                Some(next) => Self::Exact(next),
                None => Self::Overflow,
            },
            Self::Overflow => Self::Overflow,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Header {
        offset: Count,
        cause: HeaderFault,
    },
    Eof {
        part: Part,
        offset: Count,
    },
    Inflate {
        offset: Count,
        output: usize,
        cause: TINFLStatus,
    },
    Checksum {
        expected: u32,
        actual: u32,
    },
    Length {
        expected: usize,
        actual: usize,
    },
    Output {
        capacity: usize,
        written: usize,
    },
    Trailing {
        bytes: Count,
    },
}

/// Immutable gzip members whose first header was validated before output admission.
pub struct Plan<'a, I>
where
    I: Iterator<Item = &'a [u8]>,
{
    segments: I,
    current: &'a [u8],
    consumed: Count,
    size_hint: usize,
}

impl<'a, I: Iterator<Item = &'a [u8]>> Plan<'a, I> {
    /// Validates the header while retaining the segmented source.
    /// `hint` is the untrusted final member size, not the combined decoded size.
    pub fn try_segments(segments: I, hint: usize) -> Result<Self, Failure> {
        Self::try_header::<0, Infallible>(segments, hint, None, &[]).map_err(Checked::into_work)
    }

    fn try_header<const N: usize, E: Copy>(
        mut segments: I,
        hint: usize,
        checksum: Option<&Hasher>,
        checks: &[Check<'_, E>; N],
    ) -> Result<Self, Checked<Failure, E>> {
        let mut plan = Self {
            current: segments.next().unwrap_or_default(),
            segments,
            consumed: Count::ZERO,
            size_hint: hint,
        };
        plan.header(checksum, checks)
            .map_err(|error| error.failed::<Failure>(0))?;
        Ok(plan)
    }

    fn next<const N: usize, E: Copy>(
        &mut self,
        checks: &[Check<'_, E>; N],
    ) -> Result<Option<&'a [u8]>, E> {
        while self.current.is_empty() {
            for check in checks {
                check.check()?;
            }
            match self.segments.next() {
                Some(bytes) => self.current = bytes,
                None => return Ok(None),
            }
        }
        let len = self.current.len();
        Ok(Some(
            &self.current[..if N == 0 { len } else { len.min(checked::STEP) }],
        ))
    }

    fn chunk<const N: usize, E: Copy>(
        &mut self,
        part: Part,
        checks: &[Check<'_, E>; N],
    ) -> Result<&'a [u8], Checked<Error, E>> {
        self.next(checks).map_err(Checked::Check)?.ok_or_else(|| {
            Error::Eof {
                part,
                offset: self.consumed,
            }
            .into()
        })
    }

    fn take(&mut self, maximum: usize) -> &'a [u8] {
        let (prefix, rest) = self.current.split_at(maximum.min(self.current.len()));
        self.current = rest;
        self.consumed = self.consumed.add(prefix.len());
        prefix
    }

    fn read<const K: usize, const N: usize, E: Copy>(
        &mut self,
        part: Part,
        checks: &[Check<'_, E>; N],
    ) -> Result<[u8; K], Checked<Error, E>> {
        if let Some((bytes, rest)) = self.current.split_first_chunk::<K>() {
            self.current = rest;
            self.consumed = self.consumed.add(K);
            return Ok(*bytes);
        }
        let mut bytes = [0; K];
        let mut tail = bytes.as_mut_slice();
        while !tail.is_empty() {
            self.chunk(part, checks)?;
            let prefix = self.take(tail.len());
            let (head, rest) = tail.split_at_mut(prefix.len());
            head.copy_from_slice(prefix);
            tail = rest;
        }
        Ok(bytes)
    }

    fn remaining<const N: usize, E: Copy>(
        &mut self,
        checks: &[Check<'_, E>; N],
    ) -> Result<Count, E> {
        let mut bytes = Count::Exact(self.current.len());
        for segment in &mut self.segments {
            for check in checks {
                check.check()?;
            }
            bytes = bytes.add(segment.len());
        }
        Ok(bytes)
    }

    fn header<const N: usize, E: Copy>(
        &mut self,
        checksum: Option<&Hasher>,
        checks: &[Check<'_, E>; N],
    ) -> Result<(), Checked<Error, E>> {
        let offset = self.consumed;
        let header = self.read::<10, N, E>(Part::Header, checks)?;
        let [first, second, method, flags, ..] = header;
        let fault = if [first, second] != [0x1f, 0x8b] {
            Some((
                offset,
                HeaderFault::Magic {
                    actual: [first, second],
                },
            ))
        } else if method != 8 {
            Some((offset.add(2), HeaderFault::Method { actual: method }))
        } else if flags & FLAG_RESERVED != 0 {
            Some((offset.add(3), HeaderFault::Flags { actual: flags }))
        } else {
            None
        };
        if let Some((offset, cause)) = fault {
            return Err(Error::Header { offset, cause }.into());
        }
        if flags & FLAG_HEADER_CRC == 0 {
            return self.header_tail(flags, [], checks);
        }
        let mut checksum = checksum.cloned().unwrap_or_default();
        checksum.update(&header);
        self.header_tail(flags, [checksum], checks)
    }

    fn header_tail<const N: usize, const H: usize, E: Copy>(
        &mut self,
        flags: u8,
        mut checksum: [Hasher; H],
        checks: &[Check<'_, E>; N],
    ) -> Result<(), Checked<Error, E>> {
        if flags & FLAG_EXTRA != 0 {
            let length = self.read(Part::Extra, checks)?;
            for crc in &mut checksum {
                crc.update(&length);
            }
            let mut left = usize::from(u16::from_le_bytes(length));
            while left != 0 {
                for check in checks {
                    check.check().map_err(Checked::Check)?;
                }
                let window = self.chunk(Part::Extra, checks)?;
                let bytes = self.take(left.min(window.len()));
                for crc in &mut checksum {
                    crc.update(bytes);
                }
                left -= bytes.len();
            }
        }
        for (flag, part) in [(FLAG_NAME, Part::Name), (FLAG_COMMENT, Part::Comment)] {
            if flags & flag != 0 {
                loop {
                    for check in checks {
                        check.check().map_err(Checked::Check)?;
                    }
                    let window = self.chunk(part, checks)?;
                    let end = scan::Match::find(0, window);
                    let bytes = self.take(end.map_or(window.len(), |found| found.end().get()));
                    for crc in &mut checksum {
                        crc.update(bytes);
                    }
                    if end.is_some() {
                        break;
                    }
                }
            }
        }
        for crc in checksum {
            let offset = self.consumed;
            let expected = u16::from_le_bytes(self.read(Part::HeaderChecksum, checks)?);
            let actual = crc.finalize() as u16;
            if actual != expected {
                return Err(Error::Header {
                    offset,
                    cause: HeaderFault::Checksum { expected, actual },
                }
                .into());
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Failure {
    cause: Error,
    written: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecodeError {
    Stream(Failure),
    SizeLimit {
        actual: usize,
        limit: usize,
    },
    Allocation {
        requested: usize,
        available: usize,
        cause: storage::AllocError<credit::Error>,
    },
}

impl From<Failure> for DecodeError {
    fn from(failure: Failure) -> Self {
        Self::Stream(failure)
    }
}

impl Failure {
    const fn new(cause: Error, written: usize) -> Self {
        Self { cause, written }
    }

    pub const fn error(&self) -> Error {
        self.cause
    }

    pub const fn written(&self) -> usize {
        self.written
    }
}

const _: () = assert!(mem::size_of::<Count>() == 2 * mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<Error>() <= 5 * mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<Failure>() <= 6 * mem::size_of::<usize>());
