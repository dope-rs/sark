use std::{mem, ops};

use map::{Owned, record::Entry};
use o3::{
    alloc,
    buffer::{
        self,
        pool::{self, owners, packed::Records},
        storage::Shared,
    },
};
use packed::{Iter, RangeIter, Record};

use crate::{
    field::metadata::{self, lower::plain::Error, map, packed, section::storage},
    request::query::Entries,
};

#[derive(Debug)]
#[repr(transparent)]
pub struct Decoded<S = pool::Span, const PREFIX: usize = 0> {
    pub(in crate::field::metadata) storage: Records<S, PREFIX>,
}

type Frozen = pool::Span<owners::Plain, pool::Owned, pool::Frozen>;

impl<S, const PREFIX: usize> Decoded<S, PREFIX> {
    pub fn from_packed(storage: Records<S, PREFIX>) -> Self {
        Self { storage }
    }
}

impl<S, const PREFIX: usize> From<Decoded<S, PREFIX>> for Records<S, PREFIX> {
    fn from(decoded: Decoded<S, PREFIX>) -> Self {
        decoded.storage
    }
}

impl Decoded {
    /// Validates arbitrary storage once before exposing infallible iteration.
    pub fn try_from(storage: pool::Span) -> Result<Self, storage::Fault> {
        Ok(<Self as storage::Block>::from(storage::Finished::try_from(
            storage,
        )?))
    }
}

impl<const PREFIX: usize> Decoded<pool::Span, PREFIX> {
    pub fn target(&self, range: ops::Range<usize>) -> Option<Entries<'_, true>> {
        Entries::target(self.storage.owner(), range)
    }

    pub fn freeze(self) -> Decoded<Frozen, PREFIX> {
        Decoded {
            storage: buffer::raw::Freeze::freeze(self.storage),
        }
    }

    /// Consumes the record proof and returns its exclusively owned storage.
    pub fn into_lease(self) -> pool::Span {
        self.storage.into_inner()
    }
}

impl<const PREFIX: usize> From<Decoded<pool::Span, PREFIX>> for Shared {
    fn from(value: Decoded<pool::Span, PREFIX>) -> Self {
        value.into_lease().freeze().into_shared()
    }
}

impl<S: buffer::raw::Source, const PREFIX: usize> Decoded<S, PREFIX> {
    pub fn iter(&self) -> Iter<'_> {
        Iter(self.storage.iter())
    }

    pub fn len(&self) -> usize {
        self.iter().count()
    }

    pub fn is_empty(&self) -> bool {
        self.storage.as_ref().len() == PREFIX
    }

    pub fn get(&self, name: &[u8]) -> Option<&[u8]> {
        self.storage.get(name)
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.storage.as_ref()
    }

    pub fn ranges(&self) -> RangeIter<'_> {
        RangeIter::new(self.iter(), PREFIX)
    }

    pub fn try_to_owned(&self) -> Result<Vec<Owned>, alloc::Error> {
        let mut fields = Vec::new();
        for field in self.iter() {
            alloc::raw::Vacant::try_one::<true>(&mut fields)?.insert(Owned::try_from(field)?);
        }
        Ok(fields)
    }
}

impl<const PREFIX: usize> Decoded<Frozen, PREFIX> {
    pub fn retain(self) -> Decoded<Shared, PREFIX> {
        Decoded {
            storage: self.storage.retain(),
        }
    }
}

impl<const PREFIX: usize> metadata::Metadata for Decoded<pool::Span, PREFIX> {
    type Iter<'a> = Iter<'a>;

    fn fields(&self) -> Self::Iter<'_> {
        Iter(self.storage.iter())
    }
}

impl<const PREFIX: usize> storage::Block for Decoded<pool::Span, PREFIX> {
    type Format = Self;

    fn from(storage: storage::Finished<Self>) -> Self {
        storage.storage
    }

    fn into_bytes(self) -> storage::Bytes {
        self.into_lease().freeze().into()
    }
}

impl<S: AsRef<[u8]>, const PREFIX: usize> AsRef<[u8]> for Decoded<S, PREFIX> {
    fn as_ref(&self) -> &[u8] {
        self.storage.as_ref()
    }
}

impl<const PREFIX: usize> PartialEq for Decoded<pool::Span, PREFIX> {
    fn eq(&self, other: &Self) -> bool {
        self.storage.as_ref() == other.storage.as_ref()
    }
}

impl<const PREFIX: usize> Eq for Decoded<pool::Span, PREFIX> {}

impl<'a, const PREFIX: usize> IntoIterator for &'a Decoded<pool::Span, PREFIX> {
    type Item = Entry<'a>;
    type IntoIter = Iter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        Iter(self.storage.iter())
    }
}

const _: () = assert!(mem::size_of::<Decoded>() == mem::size_of::<Frozen>());
const _: () = assert!(mem::size_of::<Option<Decoded>>() == mem::size_of::<Decoded>());

impl<const PREFIX: usize> storage::Writer<Decoded<pool::Span, PREFIX>> {
    pub fn try_field(&mut self) -> Result<Record<'_>, Error> {
        let output = self.lease.storage.try_field()?;
        Ok(Record { output })
    }
}
