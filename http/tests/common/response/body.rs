use std::cell::Cell;

use o3::{
    buffer::{write, write::consume},
    mem::Rejected,
};
use sark_http::payload::response::{Encode, bounded, encoded, exact};

pub struct Body<'a, B> {
    pub bytes: &'a [u8],
    pub bound: B,
    pub encodes: &'a Cell<usize>,
}

impl bounded::Body for Body<'_, usize> {
    fn prepare(self) -> impl encoded::raw::Prepared {
        (self.bound, self)
    }
}

impl encoded::Source<false> for Body<'_, (Result<usize, exact::Overflow>, &Cell<usize>)> {
    type Error = exact::Overflow;

    fn try_prepare(self) -> Result<impl encoded::raw::Prepared, Rejected<Self, Self::Error>> {
        let (limit, calls) = self.bound;
        calls.set(calls.get() + 1);
        match limit {
            Ok(len) => Ok((len, self)),
            Err(error) => Err(Rejected::new(self, error)),
        }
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

pub struct Short;

impl exact::Body for Short {
    fn encoded_len(&self) -> usize {
        2
    }
}

impl Encode for Short {
    fn encode<W>(self, out: &mut W) -> Result<(), consume::Error>
    where
        W: write::Sink<Error = consume::Error>,
    {
        out.write_slice(b"x")
    }
}
