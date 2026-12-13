use std::cell::Cell;

use o3::{
    buffer::{write, write::consume},
    mem::Rejected,
};
use sark_core::http::payload::response::{Encode, bounded, encoded, exact};

pub struct Body<'a, B> {
    pub bytes: &'a [u8],
    pub bound: B,
    pub encodes: &'a Cell<usize>,
}

impl bounded::Body for Body<'_, usize> {
    fn prepare(self) -> impl encoded::Prepared {
        (self.bound, self)
    }
}

impl encoded::Source<false> for Body<'_, (Result<usize, exact::Overflow>, &Cell<usize>)> {
    type Error = exact::Overflow;

    fn try_prepare(self) -> Result<impl encoded::Prepared, Rejected<Self, Self::Error>> {
        let (limit, calls) = self.bound;
        calls.set(calls.get() + 1);
        match limit {
            Ok(len) => Ok((len, self)),
            Err(error) => Err(Rejected::new(self, error)),
        }
    }
}

impl encoded::Prepared for Body<'_, (usize, &Cell<usize>, Option<&Cell<usize>>)> {
    fn limit(&self) -> usize {
        self.bound.0
    }

    fn into_parts(self) -> (usize, impl Encode) {
        (self.bound.0, self)
    }

    fn borrowed(&self) -> Option<impl Encode + '_> {
        let calls = self.bound.1;
        calls.set(calls.get() + 1);
        Some(Body {
            bytes: self.bytes,
            bound: (),
            encodes: self.bound.2?,
        })
    }
}

impl<B> Encode for Body<'_, B> {
    fn encode<W>(self, out: &mut W) -> Result<(), consume::Error>
    where
        W: write::Sink<Error = consume::Error>,
    {
        self.encodes.set(self.encodes.get() + 1);
        out.write_slice(self.bytes)
    }
}

pub struct Mismatch<'a>(pub &'a [u8]);

impl exact::Body for Mismatch<'_> {
    fn encoded_len(&self) -> usize {
        2
    }
}

impl Encode for Mismatch<'_> {
    fn encode<W>(self, out: &mut W) -> Result<(), consume::Error>
    where
        W: write::Sink<Error = consume::Error>,
    {
        out.write_pair(b"x", self.0)
    }
}
