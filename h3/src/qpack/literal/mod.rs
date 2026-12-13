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

pub(crate) enum LiteralBytes<'a, S: sources::Source + ?Sized + 'a> {
    Borrowed(&'a [u8]),
    Split(record::Span<'a>),
    Cursor(sources::Span<'a, S::Chunks<'a>>),
}

pub(crate) struct Literal<'a, S: sources::Source + ?Sized + 'a = [u8]> {
    bytes: LiteralBytes<'a, S>,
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

impl<'a, S: sources::Source + ?Sized + 'a> Literal<'a, S> {
    pub(super) const fn raw_span(bytes: record::Span<'a>) -> Self {
        Self {
            bytes: LiteralBytes::Split(bytes),
            encoding: strings::Encoding::Plain,
        }
    }

    pub(super) const fn new<const BITS: u8>(first: u8, bytes: LiteralBytes<'a, S>) -> Self
    where
        integer::PrefixedInt<BITS>: Prefix,
    {
        let encoding = match first & <integer::PrefixedInt<BITS> as Prefix>::HUFFMAN_BIT {
            0 => strings::Encoding::Plain,
            _ => strings::Encoding::Huffman,
        };
        Self { bytes, encoding }
    }

    fn encoded_len(&self) -> usize {
        match &self.bytes {
            LiteralBytes::Borrowed(bytes) => bytes.len(),
            LiteralBytes::Split(bytes) => bytes.len(),
            LiteralBytes::Cursor(span) => span.len(),
        }
    }

    pub(super) fn write_to<W>(&self, out: &mut W, max_len: usize) -> Result<usize, Error>
    where
        W: write::Sink,
        Error: From<W::Error>,
    {
        let (_, len) = self.decode(self.encoded_len(), sink::Limited::new(out, max_len))?;
        Ok(max_len - len)
    }

    fn decode<W: Output>(&self, encoded: usize, out: W) -> Result<(W, usize), Error> {
        fn feed<W: Output>(string: &mut strings::Cursor, out: W, bytes: &[u8]) -> Result<W, Error> {
            match string.feed_into(bytes, out) {
                Ok((_, out)) => Ok(out),
                Err(failure) => match failure.cause {
                    decoder::DecodeError::InvalidEncoding(_) => Err(Error::LiteralEncoding),
                    decoder::DecodeError::Sink(error) => Err(failure.sink.reject(error)),
                },
            }
        }
        let mut string = strings::Cursor::new(encoded, self.encoding);
        let out = match &self.bytes {
            LiteralBytes::Borrowed(bytes) => feed(&mut string, out, bytes)?,
            LiteralBytes::Split(bytes) => {
                let (first, second) = bytes.parts();
                let out = feed(&mut string, out, first)?;
                feed(&mut string, out, second)?
            }
            LiteralBytes::Cursor(span) => {
                let mut out = out;
                for bytes in span.chunks() {
                    out = feed(&mut string, out, bytes)?;
                }
                out
            }
        };
        match string.finish() {
            Ok(len) => Ok((out, len)),
            Err(decoder::Error) => Err(Error::LiteralEncoding),
        }
    }

    fn borrow(&self, max_len: usize) -> Result<Option<(record::Span<'a>, usize)>, Error> {
        match self.encoding {
            strings::Encoding::Huffman => return Ok(None),
            strings::Encoding::Plain => {}
        }
        let bytes = match &self.bytes {
            LiteralBytes::Borrowed(bytes) => record::Span::from_slice(bytes),
            LiteralBytes::Split(bytes) => *bytes,
            LiteralBytes::Cursor(span) => {
                let Some((first, second)) = span.as_slices() else {
                    return Ok(None);
                };
                record::Span::new(first, second)
            }
        };
        let left = match max_len.checked_sub(bytes.len()) {
            Some(left) => left,
            None => {
                if matches!(&self.bytes, LiteralBytes::Cursor(_)) && !bytes.parts().1.is_empty() {
                    return Ok(None);
                }
                return Err(Error::FieldCapacity {
                    available: max_len,
                    required: bytes.len(),
                });
            }
        };
        Ok(Some((bytes, left)))
    }

    pub(super) fn retained<'scratch, F>(
        &self,
        scratch: &'scratch mut Vec<u8>,
        max_len: usize,
    ) -> Result<(F, usize), Error>
    where
        'a: 'scratch,
        F: From<record::Span<'scratch>>,
    {
        if let Some((bytes, left)) = self.borrow(max_len)? {
            return Ok((F::from(bytes), left));
        }
        scratch.clear();
        let out = if let Some(bytes) = self.contiguous(max_len) {
            decoder::Decoder::try_stage(bytes, scratch).map_err(|error| match error {
                decoder::DecodeError::InvalidEncoding(_) => Error::LiteralEncoding,
                decoder::DecodeError::Sink(error) => Error::from(error),
            })?
        } else {
            let encoded = self.encoded_len();
            let bound = match self.encoding {
                strings::Encoding::Plain => encoded,
                strings::Encoding::Huffman => encoded.saturating_mul(2),
            };
            let out = write::Staged::try_reserve(scratch, bound.min(max_len))?;
            self.decode(encoded, out)?.0
        };
        let bytes = out.commit();
        Ok((
            F::from(record::Span::from_slice(bytes)),
            max_len - bytes.len(),
        ))
    }

    fn contiguous(&self, max_len: usize) -> Option<&'a [u8]> {
        match &self.bytes {
            LiteralBytes::Borrowed(bytes) if bytes.len() <= max_len.min(u32::MAX as usize) / 2 => {
                Some(bytes)
            }
            _ => None,
        }
    }

    pub(super) fn validate(&self, max_len: usize) -> Result<(usize, block::Validation), Error> {
        if matches!(self.encoding, strings::Encoding::Huffman)
            && let Some(bytes) = self.contiguous(max_len)
        {
            let (decoder, value, len) = decoder::Decoder::check(bytes)
                .map_err(|_failure| Error::LiteralEncoding)?
                .into_parts();
            decoder.finish().map_err(|_error| Error::LiteralEncoding)?;
            return Ok((max_len - len, value.finish()));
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
