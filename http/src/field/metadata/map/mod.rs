//! Packed metadata maps and their borrowed records.

use std::mem;

use metadata::packed::{self, RangeIter, prefix::Prefix};
use o3::{
    alloc,
    alloc::{BoxSliceExt as _, VecExt as _},
    buffer::write::{self, Sink as _, consume},
};
use record::Entry;

use crate::field::metadata;

pub mod record;

#[derive(PartialEq, Eq)]
pub struct Owned {
    pub name: Vec<u8>,
    pub value: Vec<u8>,
    pub indexing: crate::field::Indexing,
}

impl Owned {
    pub fn try_new(name: &[u8], value: &[u8]) -> Result<Self, alloc::Exhausted> {
        Ok(Self {
            name: Box::<[u8]>::try_copy(name)?.into_vec(),
            value: Box::<[u8]>::try_copy(value)?.into_vec(),
            indexing: crate::field::Indexing::Allowed,
        })
    }

    pub fn as_ref(&self) -> Entry<'_> {
        Entry::new(&self.name, &self.value).with_index(self.indexing)
    }

    pub fn with_index(mut self, indexing: crate::field::Indexing) -> Self {
        self.indexing = indexing;
        self
    }
}

impl TryFrom<Entry<'_>> for Owned {
    type Error = alloc::Exhausted;

    fn try_from(field: Entry<'_>) -> Result<Self, Self::Error> {
        Ok(Self::try_new(field.name, field.value)?.with_index(field.indexing))
    }
}

#[derive(Clone)]
pub struct OwnedIter<'a> {
    fields: &'a [Owned],
}

impl<'a> Iterator for OwnedIter<'a> {
    type Item = Entry<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let (field, rest) = self.fields.split_first()?;
        self.fields = rest;
        Some(field.as_ref())
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.fields.len();
        (len, Some(len))
    }
}

impl ExactSizeIterator for OwnedIter<'_> {}

impl metadata::Metadata for Vec<Owned> {
    type Iter<'a> = OwnedIter<'a>;

    fn fields(&self) -> Self::Iter<'_> {
        OwnedIter {
            fields: self.as_slice(),
        }
    }
}

/// One contiguous packed field block with no secondary-owner slot.
#[derive(PartialEq, Eq)]
pub struct Fields {
    bytes: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Reserve(alloc::Error),
    Write(consume::Error),
    ComponentTooLarge { len: usize },
    ValueLengthMismatch { expected: usize, actual: usize },
}

fn packed_len(len: usize) -> Result<u32, usize> {
    if len > u32::MAX as usize {
        return Err(len);
    }
    Ok(len as u32)
}

impl From<usize> for Error {
    fn from(len: usize) -> Self {
        Self::ComponentTooLarge { len }
    }
}

impl metadata::Metadata for Fields {
    type Iter<'a> = packed::raw::Iter<'a>;

    fn fields(&self) -> Self::Iter<'_> {
        self.iter()
    }
}

impl Fields {
    pub const fn new() -> Self {
        Self { bytes: Vec::new() }
    }

    pub fn try_with(capacity: usize) -> Result<Self, Error> {
        Ok(Self {
            bytes: Vec::try_new(capacity).map_err(Error::Reserve)?,
        })
    }

    pub fn push(&mut self, name: &[u8], value: &[u8]) -> Result<(), Error> {
        self.push_entry(Entry::new(name, value))
    }

    pub fn push_entry(&mut self, field: Entry<'_>) -> Result<(), Error> {
        let mut writer = self.try_entry(field.name, field.value.len(), field.indexing)?;
        writer.write_slice(field.value).map_err(Error::Write)?;
        writer.commit()
    }

    pub fn try_entry(
        &mut self,
        name: &[u8],
        vlen: usize,
        indexing: crate::field::Indexing,
    ) -> Result<ValueWriter<'_>, Error> {
        let nwire = packed_len(name.len())?;
        let vwire = packed_len(vlen)?;
        let added = Prefix::LEN
            .checked_add(name.len())
            .and_then(|added| added.checked_add(vlen))
            .ok_or(Error::Reserve(alloc::Error::Overflow))?;
        let mut stage = write::Staged::<_, usize>::try_reserve(&mut self.bytes, added)
            .map_err(Error::Reserve)?;
        stage
            .write_slices([&Prefix::new(nwire, vwire, indexing).to_bytes(), name])
            .map_err(Error::Write)?;
        Ok(ValueWriter {
            stage,
            expected: vlen,
        })
    }

    pub fn iter(&self) -> packed::raw::Iter<'_> {
        packed::raw::Iter::new(self)
    }

    pub fn get(&self, name: &[u8]) -> Option<&[u8]> {
        self.iter()
            .find(|field| field.name == name)
            .map(|field| field.value)
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.bytes.as_ref()
    }

    pub fn ranges(&self) -> RangeIter<'_> {
        RangeIter::new(self.iter(), 0)
    }
}

impl Default for Fields {
    fn default() -> Self {
        Self::new()
    }
}

/// One unpublished field value in its original packed owner.
pub struct ValueWriter<'a> {
    stage: write::Staged<&'a mut Vec<u8>, usize>,
    expected: usize,
}

impl ValueWriter<'_> {
    pub fn commit(self) -> Result<(), Error> {
        let missing = self.stage.capacity() - self.stage.len();
        if missing != 0 {
            return Err(Error::ValueLengthMismatch {
                expected: self.expected,
                actual: self.expected - missing,
            });
        }
        self.stage.commit();
        Ok(())
    }
}

impl write::Sink for ValueWriter<'_> {
    type Error = consume::Error;

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Self::Error> {
        self.stage.write_slice(bytes)
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Self::Error> {
        self.stage.write_slices(slices)
    }
}

const _: () = assert!(mem::size_of::<OwnedIter<'static>>() == mem::size_of::<&[Owned]>());
