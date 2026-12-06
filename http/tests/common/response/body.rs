use std::cell::Cell;

use o3::buffer::{write, write::consume};
use sark_http::payload::response::{Encode, bounded, encoded, exact};

pub struct Body<'a, B> {
    pub bytes: &'a [u8],
    pub bound: B,
    pub encodes: &'a Cell<usize>,
}

impl bounded::Body for Body<'_, usize> {
    fn max_len(&self) -> usize {
        self.bound
    }
}

impl encoded::Source<false> for Body<'_, (Result<usize, exact::Overflow>, &Cell<usize>)> {
    type Error = exact::Overflow;

    fn try_limit(&self) -> Result<usize, Self::Error> {
        let (limit, calls) = self.bound;
        calls.set(calls.get() + 1);
        limit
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
