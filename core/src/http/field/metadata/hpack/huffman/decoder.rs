use core::convert::Infallible;

use o3::{
    alloc,
    base::num::bounded,
    buffer::write::{self, Sink},
};

use crate::http::field::metadata::{
    Decoded,
    block::{self, buffer::Sealed},
    hpack::huffman::{BYTE_DECODE_MASK, BYTE_ERROR, BYTE_MAYBE_EOS, BYTE_TABLE},
};

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Error;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum DecodeError<E> {
    InvalidEncoding(Error),
    Sink(E),
}

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Progress {
    consumed: usize,
    decoded: usize,
}

pub struct Failure<W, E> {
    pub sink: W,
    pub cause: DecodeError<E>,
    pub progress: Progress,
}

#[must_use = "consume the complete Huffman output"]
pub struct Output<W> {
    decoder: Decoder,
    sink: W,
    decoded: usize,
}

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum Tail {
    Invalid,
    Valid,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Decoder {
    state: u8,
    tail: Tail,
}

impl Tail {
    const fn from_flags(flags: u8) -> Self {
        match flags & BYTE_MAYBE_EOS {
            0 => Self::Invalid,
            _ => Self::Valid,
        }
    }
}

impl Decoder {
    pub const fn new() -> Self {
        Self {
            state: 0,
            tail: Tail::Valid,
        }
    }

    pub(in crate::http::field::metadata) fn step(
        &mut self,
        byte: u8,
    ) -> Result<([u8; 2], bounded::Usize<2>, u8), Error> {
        let [first, second, flags, next] =
            BYTE_TABLE[self.state as usize][byte as usize].to_le_bytes();
        let count = bounded::Usize::ZERO
            .try_add(usize::from(flags & (BYTE_DECODE_MASK | BYTE_ERROR)))
            .map_err(|_limit| Error)?;
        self.state = next;
        self.tail = Tail::from_flags(flags);
        Ok(([first, second], count, flags >> 4))
    }

    pub fn try_stage<'a>(
        input: &[u8],
        out: &'a mut Vec<u8>,
    ) -> Result<write::Staged<'a, usize>, DecodeError<alloc::Error>> {
        Self::stage(input, out, &mut ()).map_err(|(cause, _at)| cause)
    }

    pub(in crate::http::field::metadata) fn stage<'a>(
        input: &[u8],
        out: &'a mut Vec<u8>,
        scan: &mut impl Sealed,
    ) -> Result<write::Staged<'a, usize>, (DecodeError<alloc::Error>, Progress)> {
        let mut blocks = write::Blocks::<2>::try_new(input, out)
            .map_err(|cause| (DecodeError::Sink(cause), Progress::new(0, 0)))?;
        let mut decoder = Self::new();
        let mut consumed = 0;
        while let Some((byte, block)) = blocks.take() {
            let Ok((bytes, count)) = scan.read(&mut decoder, byte) else {
                let progress = Progress::new(consumed, blocks.into_staged().len());
                return Err((DecodeError::InvalidEncoding(Error), progress));
            };
            block.write(bytes, count);
            consumed += 1;
        }
        let staged = blocks.into_staged();
        decoder.finish().map_err(|cause| {
            (
                DecodeError::InvalidEncoding(cause),
                Progress::new(consumed, staged.len()),
            )
        })?;
        Ok(staged)
    }

    pub fn check(input: &[u8]) -> Result<Output<block::Value>, Failure<block::Value, Infallible>> {
        let mut decoder = Self::new();
        let mut sink = block::Value::new();
        let mut decoded = 0;
        for (consumed, &byte) in input.iter().enumerate() {
            let Ok((_, count)) = sink.read(&mut decoder, byte) else {
                return Err(Failure {
                    sink,
                    cause: DecodeError::InvalidEncoding(Error),
                    progress: Progress::new(consumed, decoded),
                });
            };
            decoded += count.get();
        }
        Ok(Output {
            decoder,
            sink,
            decoded,
        })
    }

    pub fn feed_count(mut self, input: &[u8]) -> Result<(Self, usize), Error> {
        let mut decoded = 0usize;
        for &byte in input {
            let (_, count) = ().read(&mut self, byte)?;
            decoded += count.get();
        }
        Ok((self, decoded))
    }

    pub fn feed_into<W: Sink>(
        self,
        input: &[u8],
        mut sink: W,
    ) -> Result<Output<W>, Failure<W, W::Error>> {
        match self.write(input, &mut sink) {
            Ok((decoder, decoded)) => Ok(Output {
                decoder,
                sink,
                decoded,
            }),
            Err((cause, progress)) => Err(Failure {
                sink,
                cause,
                progress,
            }),
        }
    }

    pub(in crate::http::field::metadata) fn write<W: Sink>(
        mut self,
        input: &[u8],
        sink: &mut W,
    ) -> Decoded<Self, W::Error> {
        let mut progress = Progress::new(0, 0);
        for &byte in input {
            let (bytes, count) = ()
                .read(&mut self, byte)
                .map_err(|cause| (DecodeError::InvalidEncoding(cause), progress))?;
            for &value in &bytes[..count.get()] {
                sink.write_byte(value)
                    .map_err(|cause| (DecodeError::Sink(cause), progress))?;
                progress.decoded += 1;
            }
            progress.consumed += 1;
        }
        Ok((self, progress.decoded))
    }

    pub fn finish(self) -> Result<(), Error> {
        match self.tail {
            Tail::Valid => Ok(()),
            Tail::Invalid => Err(Error),
        }
    }
}

impl Default for Decoder {
    fn default() -> Self {
        Self::new()
    }
}

impl<W> Output<W> {
    pub fn into_parts(self) -> (Decoder, W, usize) {
        (self.decoder, self.sink, self.decoded)
    }
}

impl Progress {
    pub(in crate::http::field::metadata) const fn new(consumed: usize, decoded: usize) -> Self {
        Self { consumed, decoded }
    }

    pub const fn consumed(self) -> usize {
        self.consumed
    }

    pub const fn decoded(self) -> usize {
        self.decoded
    }
}

const _: () = {
    assert!(core::mem::size_of::<Tail>() == core::mem::size_of::<bool>());
    assert!(core::mem::size_of::<Decoder>() == core::mem::size_of::<[u8; 2]>());
    assert!(core::mem::align_of::<Decoder>() == core::mem::align_of::<u8>());
};
