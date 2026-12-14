use o3::buffer::write;
use sark_core::http::field::metadata::{
    block,
    hpack::huffman::{decoder, source},
    integer,
    map::record,
    strings,
};

use crate::{Source as _, qpack::decoder::Error, sources};

mod sink;

trait Output: write::Sink {
    fn reject(self, error: Self::Error) -> Error;
}

impl Output for write::Staged<'_, usize> {
    fn reject(self, error: Self::Error) -> Error {
        Error::LiteralCapacity {
            written: self.len(),
            additional: error.into_parts().0.get(),
            maximum: self.capacity(),
        }
    }
}

impl<W: write::Sink> Output for sink::Limited<'_, W>
where
    Error: From<W::Error>,
{
    fn reject(self, error: Self::Error) -> Error {
        match error {
            sink::Error::Limit {
                written,
                additional: added,
                maximum,
            } => Error::LiteralCapacity {
                written,
                additional: added,
                maximum,
            },
            sink::Error::Output(cause) => cause.into(),
        }
    }
}

pub(crate) trait Bytes {
    const TRACK: bool = true;

    fn plain(&self) -> Option<record::Span<'_>>;

    fn direct(&self) -> Option<&[u8]> {
        None
    }

    fn parts(&self) -> (usize, impl Iterator<Item = &[u8]>);
}

impl<'a, I: sources::Chunks<'a>> Bytes for sources::Span<'a, I> {
    fn plain(&self) -> Option<record::Span<'_>> {
        self.as_slices().map(|(a, b)| record::Span::new(a, b))
    }

    fn parts(&self) -> (usize, impl Iterator<Item = &[u8]>) {
        (self.len(), self.chunks())
    }
}

pub(crate) struct Literal<B> {
    bytes: B,
    encoding: strings::Encoding,
}

pub(super) enum Raw<'a> {
    Plain(&'a [u8]),
    Huffman(source::Measured<'a>),
}

impl<'a> Raw<'a> {
    pub(super) fn try_new(
        bytes: &'a [u8],
        encoding: strings::Encoding,
    ) -> Result<Self, source::Overflow> {
        Ok(match encoding {
            strings::Encoding::Plain => Self::Plain(bytes),
            strings::Encoding::Huffman => Self::Huffman(source::Source::new(bytes).try_measure()?),
        })
    }

    pub(super) const fn encoded_len(&self) -> usize {
        match self {
            Self::Plain(bytes) => bytes.len(),
            Self::Huffman(measured) => measured.encoded_len(),
        }
    }

    pub(super) fn encode<const BITS: u8, W: write::Sink>(
        self,
        prefix: u8,
        out: &mut W,
    ) -> Result<(), W::Error>
    where
        integer::PrefixedInt<BITS>: Prefix,
    {
        let length = integer::PrefixedInt::<BITS>::new(self.encoded_len() as u64);
        match self {
            Self::Huffman(measured) => {
                let prefix = prefix | <integer::PrefixedInt<BITS> as Prefix>::HUFFMAN_BIT;
                length.try_encode(prefix, out)?;
                measured.try_encode(out)
            }
            Self::Plain(bytes) => {
                length.try_encode(prefix, out)?;
                out.write_slice(bytes)
            }
        }
    }
}

fn decode<'a, W: Output>(
    encoded: usize,
    encoding: strings::Encoding,
    chunks: impl IntoIterator<Item = &'a [u8]>,
    mut out: W,
) -> Result<(W, usize), Error> {
    let mut string = strings::Cursor::new(encoded, encoding);
    for bytes in chunks {
        out = match string.feed_into(bytes, out) {
            Ok((_, out)) => out,
            Err(failure) => {
                return Err(match failure.cause {
                    decoder::DecodeError::InvalidEncoding(_) => Error::LiteralEncoding,
                    decoder::DecodeError::Sink(error) => failure.sink.reject(error),
                });
            }
        };
    }
    let len = string.finish().map_err(|_error| Error::LiteralEncoding)?;
    Ok((out, len))
}

pub(super) fn write_name<W: write::Sink>(
    name: record::Span<'_>,
    out: &mut W,
    limit: usize,
) -> Result<usize, Error>
where
    Error: From<W::Error>,
{
    let (a, b) = name.parts();
    let out = sink::Limited::new(out, limit);
    let (_, len) = decode(name.len(), strings::Encoding::Plain, [a, b], out)?;
    Ok(limit - len)
}

impl<B: Bytes> Literal<B> {
    pub(super) const fn new<const BITS: u8>(first: u8, bytes: B) -> Self
    where
        integer::PrefixedInt<BITS>: Prefix,
    {
        let encoding = match first & <integer::PrefixedInt<BITS> as Prefix>::HUFFMAN_BIT {
            0 => strings::Encoding::Plain,
            _ => strings::Encoding::Huffman,
        };
        Self { bytes, encoding }
    }

    pub(super) fn write_to<W: write::Sink>(
        &self,
        out: &mut W,
        max_len: usize,
    ) -> Result<usize, Error>
    where
        Error: From<W::Error>,
    {
        let (encoded, chunks) = self.bytes.parts();
        let (_, len) = decode(
            encoded,
            self.encoding,
            chunks,
            sink::Limited::new(out, max_len),
        )?;
        Ok(max_len - len)
    }

    pub(super) fn retained<'s>(
        &'s self,
        scratch: &'s mut Vec<u8>,
        max_len: usize,
    ) -> Result<(record::Span<'s>, usize), Error> {
        let direct = match self.encoding {
            strings::Encoding::Huffman => self.contiguous(max_len),
            strings::Encoding::Plain => {
                if let Some(bytes) = self.bytes.plain() {
                    if !B::TRACK {
                        return Ok((bytes, max_len));
                    }
                    if let Some(left) = max_len.checked_sub(bytes.len()) {
                        return Ok((bytes, left));
                    }
                    if bytes.parts().1.is_empty() {
                        return Err(Error::FieldCapacity {
                            available: max_len,
                            required: bytes.len(),
                        });
                    }
                }
                None
            }
        };
        scratch.clear();
        let out = if let Some(bytes) = direct {
            decoder::Decoder::try_stage(bytes, scratch).map_err(|error| match error {
                decoder::DecodeError::InvalidEncoding(_) => Error::LiteralEncoding,
                decoder::DecodeError::Sink(error) => Error::from(error),
            })?
        } else {
            let (encoded, chunks) = self.bytes.parts();
            let bound = match self.encoding {
                strings::Encoding::Plain => encoded,
                strings::Encoding::Huffman => encoded.saturating_mul(2),
            };
            let out = write::Staged::try_reserve(scratch, bound.min(max_len))?;
            decode(encoded, self.encoding, chunks, out)?.0
        };
        let bytes = out.commit();
        Ok((
            record::Span::from_slice(bytes),
            if B::TRACK {
                max_len - bytes.len()
            } else {
                max_len
            },
        ))
    }

    fn contiguous(&self, max_len: usize) -> Option<&[u8]> {
        let bytes = self.bytes.direct()?;
        (!B::TRACK || bytes.len() <= max_len.min(u32::MAX as usize) / 2).then_some(bytes)
    }

    pub(super) fn validate(&self, max_len: usize) -> Result<(usize, block::Validation), Error> {
        if !B::TRACK
            && matches!(self.encoding, strings::Encoding::Plain)
            && let Some(bytes) = self.bytes.plain()
        {
            return Ok((max_len, block::Value::from_span(bytes).finish()));
        }
        if matches!(self.encoding, strings::Encoding::Huffman)
            && let Some(bytes) = self.contiguous(max_len)
        {
            let (decoder, value, len) = decoder::Decoder::check(bytes)
                .map_err(|_failure| Error::LiteralEncoding)?
                .into_parts();
            decoder.finish().map_err(|_error| Error::LiteralEncoding)?;
            let left = if B::TRACK { max_len - len } else { max_len };
            return Ok((left, value.finish()));
        }
        let mut scan = block::Value::new();
        let left = self.write_to(&mut scan, max_len)?;
        Ok((left, scan.finish()))
    }
}

pub(crate) trait Prefix: integer::Width {
    const HUFFMAN_BIT: u8;
}

impl Prefix for integer::PrefixedInt<3> {
    const HUFFMAN_BIT: u8 = 1 << 3;
}

impl Prefix for integer::PrefixedInt<5> {
    const HUFFMAN_BIT: u8 = 1 << 5;
}

impl Prefix for integer::PrefixedInt<7> {
    const HUFFMAN_BIT: u8 = 1 << 7;
}
