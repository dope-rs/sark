use std::ops;

use o3::buffer::{
    pool::packed,
    write::{Sink, consume},
};

use crate::field::{
    Indexing,
    metadata::{lower::plain::Error, map::record},
};

mod decoded;
pub mod prefix;

pub use decoded::Decoded;
use prefix::Prefix;
use record::Entry;

#[derive(Clone, Copy)]
pub struct Iter<'a>(pub(in crate::field::metadata) packed::Iter<'a>);

impl<'a> Iterator for Iter<'a> {
    type Item = Entry<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let field = self.0.next()?;
        let indexing = if field.flag {
            Indexing::Never
        } else {
            Indexing::Allowed
        };
        Some(Entry::new(field.name, field.value).with_index(indexing))
    }
}

pub struct RangeIter<'a> {
    current: Iter<'a>,
    offset: usize,
}

impl<'a> RangeIter<'a> {
    pub(in crate::field::metadata) fn new(current: Iter<'a>, offset: usize) -> Self {
        Self { current, offset }
    }
}

impl<'a> Iterator for RangeIter<'a> {
    type Item = (Entry<'a>, ops::Range<usize>);

    fn next(&mut self) -> Option<Self::Item> {
        let field = self.current.next()?;
        let start = self.offset + Prefix::LEN + field.name.len();
        self.offset = start + field.value.len();
        Some((field, start..self.offset))
    }
}

pub struct Record<'a> {
    output: packed::Field<'a>,
}

impl Record<'_> {
    pub fn finish(self, name: usize, indexing: Indexing) -> Result<(), Error> {
        Ok(self.output.finish(name, indexing == Indexing::Never)?)
    }
}

impl Sink for Record<'_> {
    type Error = consume::Error;

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Self::Error> {
        self.output.write_slice(bytes)
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Self::Error> {
        self.output.write_slices(slices)
    }
}
