use o3::buffer::storage;

use crate::json::{
    Error, Frame, Plain, Raw, Result, Text, Token,
    bytes::sealed::Inline,
    segment::{
        Entry, Stored, ValueKind,
        input::{Input, Split},
    },
};

/// One present field borrowed together with its unchanged backing input.
/// Its validated kind and retained range survive every projection through this borrow.
pub struct Value<'a, 'd> {
    input: &'a Input<'d>,
    value: &'a Entry,
}

impl<'a, 'd> Value<'a, 'd> {
    pub(super) fn new(input: &'a Input<'d>, value: &'a Entry) -> Self {
        Self { input, value }
    }

    pub fn is_null(&self) -> bool {
        matches!(self.value.kind, ValueKind::Null)
    }

    pub fn u64(&self) -> Result<u64> {
        match self.value.kind {
            ValueKind::Unsigned(value) => Ok(value),
            _ => Err(Error::Invalid),
        }
    }

    pub fn i64(&self) -> Result<i64> {
        self.value.kind.i64()
    }

    pub fn boolean(&self) -> Result<bool> {
        match self.value.kind {
            ValueKind::True => Ok(true),
            ValueKind::False => Ok(false),
            _ => Err(Error::Invalid),
        }
    }

    pub fn frame(&self) -> Result<Text<storage::Shared>> {
        Ok(match self.prepared()? {
            Frame::Plain(text) => text.into(),
            Frame::Decoded(text) => text,
        })
    }

    pub fn prepared(&self) -> Result<Frame<storage::Shared>> {
        match self.value.kind {
            ValueKind::String { escapes: 1.. } => match &self.value.stored {
                Stored::Decoded(decoded) => Ok(Frame::Decoded(Text::admitted(
                    decoded.try_clone().map_err(Error::Retain)?,
                ))),
                _ => Err(Error::Invalid),
            },
            _ => self.plain().map(Frame::Plain),
        }
    }

    pub fn plain(&self) -> Result<Plain<storage::Shared>> {
        let shared = match self.value.kind {
            ValueKind::String { escapes: 0 } => self.materialize::<true>(),
            _ => Err(Error::Invalid),
        };
        shared.map(Plain::admitted)
    }

    pub fn raw(&self) -> Result<Raw<storage::Shared>> {
        self.materialize::<false>().map(Raw::admitted)
    }

    pub(super) fn split(&self) -> Result<Split<'d>> {
        let (Stored::Segments(span), ValueKind::Compound(last)) =
            (&self.value.stored, self.value.kind)
        else {
            return Err(Error::Invalid);
        };
        Split::between(
            self.input,
            span.start.absolute..span.end,
            span.start.segment,
            last,
        )
    }

    fn materialize<const QUOTED: bool>(&self) -> Result<storage::Shared> {
        let trim = usize::from(QUOTED);
        match &self.value.stored {
            Stored::Bytes(span) | Stored::Frame(span) | Stored::Segments(span) => {
                span.project::<QUOTED>(self.input)
            }
            Stored::Copied(shared) => shared
                .try_get(trim..shared.len() - trim)
                .map_err(Error::Retain)?
                .ok_or(Error::Invalid),
            _ => Err(Error::Invalid),
        }
    }
}

impl<const PLAIN: bool> Inline<PLAIN> for Value<'_, '_> {
    fn token<const N: usize>(self) -> Result<Token<N>> {
        if PLAIN && !matches!(self.value.kind, ValueKind::String { escapes: 0 }) {
            return Err(Error::Invalid);
        }
        let trim = usize::from(PLAIN);
        let mut token = Token::default();
        match &self.value.stored {
            Stored::Bytes(span) | Stored::Frame(span) | Stored::Segments(span) => {
                let end = span.end - trim;
                let mut cursor = span.content::<PLAIN>(self.input)?;
                while cursor.absolute < end {
                    let chunk = cursor.chunk(self.input).ok_or(Error::Invalid)?;
                    let bytes = chunk.bytes();
                    let bytes = &bytes[..bytes.len().min(end - cursor.absolute)];
                    token.extend(bytes)?;
                    cursor.advance(chunk.advance(bytes));
                }
            }
            Stored::Copied(shared) => {
                let end = shared.len() - trim;
                token.extend(shared.as_ref().get(trim..end).ok_or(Error::Invalid)?)?;
            }
            _ => return Err(Error::Invalid),
        }
        Ok(token)
    }
}
