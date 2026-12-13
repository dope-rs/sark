use core::num::NonZero;

use o3::{alloc, buffer::write::Sink};

use crate::http::field::metadata::{
    hpack::huffman::decoder::{DecodeError, Decoder, Error, Failure, Progress},
    is_equal,
};

#[repr(transparent)]
#[derive(Copy, Clone, PartialEq, Eq)]
/// Bytes before HPACK/QPACK Huffman encoding.
pub struct Source<'a>(&'a [u8]);

/// The exact encoded length retained with its unchanged source bytes.
#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Measured<'a> {
    source: Source<'a>,
    len: usize,
}

/// An exact encoded length that cannot be represented by the destination domain.
/// Failed narrowing proves its high word is nonzero. A slice's maximum length
/// and `u8` code lengths bound the complete result by two native words.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Overflow {
    high: NonZero<usize>,
    low: usize,
}

/// A source portion whose byte count admits every `u8` code length into `u64`.
struct Chunk<'a>(&'a [u8]);

#[repr(transparent)]
#[derive(Copy, Clone, PartialEq, Eq)]
/// Bytes carrying an HPACK/QPACK Huffman bit stream.
pub struct Encoded<'a>(&'a [u8]);

pub struct Literal<'a, const N: usize> {
    plain: &'a [u8],
    coded: [u8; N],
}

#[derive(Clone, Copy)]
pub struct Shorter<'a> {
    plain: &'a [u8],
    coded: &'a [u8],
}

struct Bits {
    value: u64,
    width: u32,
}

impl<'a> Source<'a> {
    pub const fn new(input: &'a [u8]) -> Self {
        Self(input)
    }

    /// Measures each admitted chunk with `u64` sums and retains its source.
    /// Slice length and `u8` code lengths bound the total by `u128`, avoiding
    /// checked arithmetic within the byte loop.
    pub fn try_measure(self) -> Result<Measured<'a>, Overflow> {
        let encoded = self.encoded_len();
        let len = encoded as usize;
        if let Some(high) = NonZero::new((encoded >> usize::BITS) as usize) {
            return Err(Overflow { high, low: len });
        }
        Ok(Measured { source: self, len })
    }

    const fn encoded_len(self) -> u128 {
        let mut input = self.0;
        let mut bits = Chunk::take(&mut input).bits() as u128;
        while !input.is_empty() {
            bits += Chunk::take(&mut input).bits() as u128;
        }
        bits.div_ceil(8)
    }

    pub const fn shorter_len(self) -> usize {
        let encoded = self.encoded_len();
        if encoded < self.0.len() as u128 {
            encoded as usize
        } else {
            0
        }
    }

    pub fn try_encode<W: Sink>(self, out: &mut W) -> Result<(), W::Error> {
        let mut bits = Bits::EMPTY;
        for &byte in self.0 {
            bits.push(byte);
            while let Some(byte) = bits.take() {
                out.write_byte(byte)?;
            }
        }
        if let Some(last) = bits.finish() {
            out.write_byte(last)?;
        }
        Ok(())
    }
}

impl Bits {
    const EMPTY: Self = Self { value: 0, width: 0 };

    const fn push(&mut self, byte: u8) {
        let (code, width) = super::CODES[byte as usize];
        self.value = (self.value << width) | code as u64;
        self.width += width as u32;
    }

    const fn take(&mut self) -> Option<u8> {
        if self.width < 8 {
            return None;
        }
        self.width -= 8;
        Some((self.value >> self.width) as u8)
    }

    const fn finish(self) -> Option<u8> {
        if self.width == 0 {
            return None;
        }
        let padding = 8 - self.width;
        Some(((self.value << padding) | ((1 << padding) - 1)) as u8)
    }
}

impl<'a, const N: usize> Literal<'a, N> {
    pub const fn try_new(plain: &'a [u8]) -> Result<Self, usize> {
        let length = Source::new(plain).shorter_len();
        if N != length {
            return Err(length);
        }
        let mut coded = [0; N];
        if N != 0 {
            let mut bits = Bits::EMPTY;
            let mut input = plain;
            let mut written = 0;
            while let Some((&byte, rest)) = input.split_first() {
                input = rest;
                bits.push(byte);
                while let Some(byte) = bits.take() {
                    coded[written] = byte;
                    written += 1;
                }
            }
            if let Some(last) = bits.finish() {
                coded[written] = last;
            }
        }
        Ok(Self { plain, coded })
    }

    pub const fn shorter(&self) -> Shorter<'_> {
        Shorter {
            plain: self.plain,
            coded: &self.coded,
        }
    }
}

impl<'a> Shorter<'a> {
    pub const fn for_bytes(self, plain: &[u8]) -> Option<&'a [u8]> {
        if is_equal(plain, self.plain) {
            Some(self.coded)
        } else {
            None
        }
    }
}

impl Measured<'_> {
    pub const fn encoded_len(&self) -> usize {
        self.len
    }

    pub fn try_encode<W: Sink>(self, out: &mut W) -> Result<(), W::Error> {
        self.source.try_encode(out)
    }
}

impl Overflow {
    pub const fn encoded(self) -> NonZero<u128> {
        let encoded = ((self.high.get() as u128) << usize::BITS) | self.low as u128;
        NonZero::<u128>::MIN.saturating_add(encoded - 1)
    }
}

impl<'a> Chunk<'a> {
    const CAPACITY: NonZero<usize> = if usize::BITS < u64::BITS {
        NonZero::<usize>::MAX
    } else {
        NonZero::<usize>::MIN.saturating_add((u64::MAX / u8::MAX as u64) as usize - 1)
    };

    const fn take(input: &mut &'a [u8]) -> Self {
        let n = if input.len() > Self::CAPACITY.get() {
            Self::CAPACITY.get()
        } else {
            input.len()
        };
        let (bytes, tail) = input.split_at(n);
        *input = tail;
        Self(bytes)
    }

    const fn bits(self) -> u64 {
        let mut bits = 0;
        let mut input = self.0;
        while let Some((&byte, rest)) = input.split_first() {
            bits += super::CODES[byte as usize].1 as u64;
            input = rest;
        }
        bits
    }
}

const _: () = {
    assert!(usize::BITS >= u8::BITS && usize::BITS <= u64::BITS);
    assert!(size_of::<Overflow>() == 2 * size_of::<usize>());
    assert!(align_of::<Overflow>() == align_of::<usize>());
};

impl<'a> Encoded<'a> {
    pub const fn new(input: &'a [u8]) -> Self {
        Self(input)
    }

    pub fn decode(self, out: Vec<u8>) -> Result<Vec<u8>, DecodeError<alloc::Error>> {
        let (out, _) = self.write_to(out).map_err(|failure| failure.cause)?;
        Ok(out)
    }

    /// Validates the complete encoded value and returns its decoded length
    /// without materializing output bytes.
    pub fn decoded_len(self) -> Result<usize, Error> {
        let (decoder, decoded) = Decoder::new().feed_count(self.0)?;
        decoder.finish()?;
        Ok(decoded)
    }

    /// Decodes the complete value directly into a byte destination.
    pub fn write_to<W: Sink>(self, sink: W) -> Result<(W, usize), Failure<W, W::Error>> {
        let (decoder, sink, decoded) = Decoder::new().feed_into(self.0, sink)?.into_parts();
        match decoder.finish() {
            Ok(()) => Ok((sink, decoded)),
            Err(cause) => Err(Failure {
                sink,
                cause: DecodeError::InvalidEncoding(cause),
                progress: Progress::new(self.0.len(), decoded),
            }),
        }
    }
}
