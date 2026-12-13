//! Packed metadata maps and their borrowed records.

use std::{mem, ops};

use metadata::packed::{Iter, RangeIter};
use o3::{
    alloc::{self, Global},
    buffer::{
        pool::packed::{self, Grow, Records},
        write::{self, Sink as _, consume},
    },
};
use record::Entry;

use crate::field::{self, Indexing, Lower, Value, base64::Encoder, metadata};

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
            name: Global.try_copy(name)?.into_vec(),
            value: Global.try_copy(value)?.into_vec(),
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
    bytes: Records<Vec<u8>>,
}

#[derive(Default, PartialEq, Eq)]
pub struct Outbound(Fields);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PushError {
    Bare,
    Value(field::Error),
    Pack(Error),
}

impl Outbound {
    pub const fn new() -> Self {
        Self(Fields::new())
    }

    pub fn try_with(capacity: usize) -> Result<Self, Error> {
        Ok(Self(Fields::try_with(capacity)?))
    }

    pub fn push(
        &mut self,
        name: Lower<&[u8]>,
        value: &[u8],
        indexing: Indexing,
    ) -> Result<(), PushError> {
        let name = name.get();
        if name.ends_with(b"-bin") {
            if name.len() == 4 {
                return Err(PushError::Bare);
            }
        } else {
            Value::try_visible(value).map_err(PushError::Value)?;
        }
        self.0
            .push_entry(Entry::new(name, value).with_index(indexing))
            .map_err(PushError::Pack)
    }
}

impl ops::Deref for Outbound {
    type Target = Fields;

    fn deref(&self) -> &Fields {
        &self.0
    }
}

impl field::Source for Outbound {
    fn emit<'a, S: field::Sink<'a>>(&'a self, mut sink: S) -> Result<S, S::Error> {
        for entry in self.iter() {
            sink = if entry.name.ends_with(b"-bin") {
                sink.encoded_with(
                    Lower::admitted(entry.name),
                    Encoder::new(entry.value),
                    entry.indexing,
                )?
            } else {
                sink.entry(field::Entry::from_record(entry))?
            };
        }
        Ok(sink)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Reserve(alloc::Error),
    Write(consume::Error),
    ComponentTooLarge { len: usize },
    ValueLengthMismatch { expected: usize, actual: usize },
}

impl From<Grow> for Error {
    fn from(error: Grow) -> Self {
        match error {
            Grow::Reserve(cause) => Self::Reserve(cause),
            Grow::Write(cause) => Self::Write(cause),
            Grow::ComponentTooLarge { len } => Self::ComponentTooLarge { len },
            Grow::ValueLengthMismatch { expected, actual } => {
                Self::ValueLengthMismatch { expected, actual }
            }
        }
    }
}

impl metadata::Metadata for Fields {
    type Iter<'a> = Iter<'a>;

    fn fields(&self) -> Self::Iter<'_> {
        Iter(self.bytes.iter())
    }
}

impl Fields {
    pub const fn new() -> Self {
        Self {
            bytes: Records::new(),
        }
    }

    pub fn try_with(capacity: usize) -> Result<Self, Error> {
        Ok(Self {
            bytes: Records::try_with(capacity).map_err(Error::Reserve)?,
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
        let stage = self
            .bytes
            .try_entry(name, vlen, indexing == Indexing::Never)?;
        Ok(ValueWriter { stage })
    }

    pub fn iter(&self) -> Iter<'_> {
        Iter(self.bytes.iter())
    }

    pub fn get(&self, name: &[u8]) -> Option<&[u8]> {
        self.bytes.get(name)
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
    stage: packed::Value<'a>,
}

impl ValueWriter<'_> {
    pub fn commit(self) -> Result<(), Error> {
        Ok(self.stage.commit()?)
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
