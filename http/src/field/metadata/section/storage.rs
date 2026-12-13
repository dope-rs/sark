use core::{mem, ops};
use std::collections;

use o3::{
    base::num::bounded,
    buffer::{
        pool::{self, owners, packed},
        storage,
        write::consume,
    },
};

use crate::{
    field::{
        self,
        metadata::{
            map::record,
            packed::{Decoded, prefix},
        },
    },
    payload::compress::dynamic::ENTRY_OVERHEAD,
    request::query::Entries,
};

type Frozen = pool::Span<owners::Plain, pool::Owned, pool::Frozen>;

const MAX_SLOT: u32 = u16::MAX as u32 - Tag::USER_BASE as u32;

/// A schema slot representable after the reserved metadata tags.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Slot(bounded::raw::U32<0, MAX_SLOT>);

impl Slot {
    pub const fn exact<const VALUE: u32>() -> Self {
        Self(bounded::raw::U32::exact::<VALUE>())
    }

    pub const fn get(self) -> u32 {
        self.0.get()
    }
}

#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Tag(u16);

impl Tag {
    pub const PREFIX_LEN: usize = mem::size_of::<u16>() + mem::size_of::<u32>() + 1;

    pub const PATH: Self = Self(0);
    pub const CONTENT_LENGTH: Self = Self(1);
    pub const AUTHORITY: Self = Self(2);
    pub const HOST: Self = Self(3);
    pub const PROTOCOL: Self = Self(4);
    const USER_BASE: u16 = 6;
    pub const USER: Self = Self(Self::USER_BASE);

    pub const fn user(slot: Slot) -> Self {
        Self(slot.get() as u16 + Self::USER_BASE)
    }

    pub const fn user_slot(self) -> Option<Slot> {
        match bounded::raw::U32::new(self.0.wrapping_sub(Self::USER_BASE) as u32) {
            Some(slot) => Some(Slot(slot)),
            None => None,
        }
    }

    pub fn prefix(self, len: usize) -> Option<[u8; Self::PREFIX_LEN]> {
        self.prefix_with(len, field::Indexing::Allowed)
    }

    pub fn prefix_with(
        self,
        len: usize,
        indexing: field::Indexing,
    ) -> Option<[u8; Self::PREFIX_LEN]> {
        if len > u32::MAX as usize {
            return None;
        }
        Some(self.prefix_u32(len as u32, indexing))
    }

    pub(in crate::field::metadata) fn prefix_u32(
        self,
        len: u32,
        indexing: field::Indexing,
    ) -> [u8; Self::PREFIX_LEN] {
        let tag = self.0.to_ne_bytes();
        let len = len.to_ne_bytes();
        [
            tag[0],
            tag[1],
            len[0],
            len[1],
            len[2],
            len[3],
            indexing as u8,
        ]
    }
}

#[doc(hidden)]
pub struct Fields {
    storage: Frozen,
}

impl Fields {
    pub fn target(&self, range: ops::Range<usize>) -> Option<Entries<'_, true>> {
        Entries::target(&self.storage, range)
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.storage.as_ref()
    }

    pub fn iter_from(&self, offset: usize) -> Result<Iter<'_>, Fault> {
        let bytes = self.storage.as_ref();
        let Some(bytes) = bytes.get(offset..) else {
            return Err(Fault::Start {
                offset,
                len: bytes.len(),
            });
        };
        Ok(Iter { bytes, offset })
    }
}

#[doc(hidden)]
pub struct Bytes {
    storage: Frozen,
}

impl From<Frozen> for Bytes {
    fn from(storage: Frozen) -> Self {
        Self { storage }
    }
}

impl From<Bytes> for Frozen {
    fn from(bytes: Bytes) -> Self {
        bytes.storage
    }
}

impl AsRef<[u8]> for Bytes {
    fn as_ref(&self) -> &[u8] {
        self.storage.as_ref()
    }
}

impl From<Bytes> for storage::Shared {
    fn from(value: Bytes) -> Self {
        value.storage.into_shared()
    }
}

pub struct Iter<'a> {
    bytes: &'a [u8],
    offset: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    Indexing {
        offset: usize,
        value: u8,
    },
    Packed {
        offset: usize,
        cause: prefix::Error,
    },
    Start {
        offset: usize,
        len: usize,
    },
    Record {
        offset: usize,
        required: usize,
        available: usize,
    },
    Overflow {
        offset: usize,
        added: usize,
    },
}

impl<'a> Iterator for Iter<'a> {
    type Item = Result<(Tag, ops::Range<usize>, &'a [u8]), Fault>;

    fn next(&mut self) -> Option<Self::Item> {
        (!self.bytes.is_empty()).then(|| {
            let bytes = self.bytes;
            let offset = self.offset;
            let Some((prefix, tail)) = bytes.split_at_checked(Tag::PREFIX_LEN) else {
                return Err(Fault::Record {
                    offset,
                    required: Tag::PREFIX_LEN,
                    available: bytes.len(),
                });
            };
            let tag = Tag(u16::from_ne_bytes([prefix[0], prefix[1]]));
            field::Indexing::from_byte(prefix[6]).ok_or(Fault::Indexing {
                offset,
                value: prefix[6],
            })?;
            let len = u32::from_ne_bytes([prefix[2], prefix[3], prefix[4], prefix[5]]) as usize;
            let start = offset.checked_add(Tag::PREFIX_LEN).ok_or(Fault::Overflow {
                offset,
                added: Tag::PREFIX_LEN,
            })?;
            let end = start.checked_add(len).ok_or(Fault::Overflow {
                offset: start,
                added: len,
            })?;
            let Some((value, rest)) = tail.split_at_checked(len) else {
                return Err(Fault::Record {
                    offset,
                    required: end - offset,
                    available: bytes.len(),
                });
            };
            self.bytes = rest;
            self.offset = end;
            Ok((tag, start..end, value))
        })
    }
}

#[doc(hidden)]
pub trait Format: Sized {
    const PREFIX: &'static [u8];

    fn try_parse(storage: pool::Span) -> Result<Self, Fault>;
    fn try_reset(storage: pool::Span) -> Result<Self, consume::Error>;
}

impl Format for pool::Field<{ Tag::PREFIX_LEN }> {
    const PREFIX: &'static [u8] = &[];

    fn try_parse(storage: pool::Span) -> Result<Self, Fault> {
        let records = Iter {
            bytes: storage.as_ref(),
            offset: 0,
        };
        for record in records {
            record?;
        }
        Ok(storage.into())
    }

    fn try_reset(mut storage: pool::Span) -> Result<Self, consume::Error> {
        storage.truncate(0);
        Ok(storage.into())
    }
}

impl<const N: usize> Format for Decoded<pool::Span, N> {
    const PREFIX: &'static [u8] = &[0; N];

    fn try_parse(storage: pool::Span) -> Result<Self, Fault> {
        let fault = match packed::Records::try_from(storage) {
            Ok(records) => return Ok(Self::from_packed(records)),
            Err(fault) => fault,
        };
        let (offset, cause) = match fault {
            packed::Fault::Start { available: room } => {
                return Err(Fault::Record {
                    offset: 0,
                    required: N,
                    available: room,
                });
            }
            packed::Fault::Header {
                offset,
                available: room,
            } => (
                offset,
                prefix::Error::Prefix {
                    required: packed::LEN,
                    available: room,
                },
            ),
            packed::Fault::Flag { offset, value } => (offset, prefix::Error::Indexing { value }),
            packed::Fault::Payload {
                offset,
                required,
                available: room,
            } => (
                offset,
                prefix::Error::Payload {
                    required,
                    available: room,
                },
            ),
        };
        Err(Fault::Packed { offset, cause })
    }

    fn try_reset(storage: pool::Span) -> Result<Self, consume::Error> {
        Ok(Self::from_packed(packed::Records::try_new(storage)?))
    }
}

/// Storage whose complete records belong to this exact block and prefix contract.
#[repr(transparent)]
pub struct Finished<B: Block> {
    pub(in crate::field::metadata) storage: B::Format,
}

impl<B: Block> Finished<B> {
    pub fn try_from(storage: pool::Span) -> Result<Self, Fault> {
        Ok(Self {
            storage: B::Format::try_parse(storage)?,
        })
    }
}

/// An empty block initialized with its own prefix; only record producers can edit it.
#[repr(transparent)]
pub struct Writer<B: Block> {
    pub(in crate::field::metadata) lease: B::Format,
}

impl<B: Block> Writer<B> {
    /// Retained layout for a field-list limit that charges 32 bytes per field.
    pub fn try_layout(
        base: pool::Layout,
        limit: usize,
    ) -> Result<pool::Layout, (usize, pool::LayoutError)> {
        let prefix = B::PREFIX.len();
        if prefix == 0 {
            return Ok(base);
        }
        let capacity = if limit <= ENTRY_OVERHEAD {
            limit.max(prefix)
        } else {
            let covered = ENTRY_OVERHEAD - prefix::Prefix::LEN;
            limit
                .checked_add(prefix.saturating_sub(covered))
                .ok_or((limit, pool::LayoutError::CapTooWide))?
        };
        pool::Layout::new(base.slots() as usize, capacity).map_err(|error| (capacity, error))
    }

    pub fn try_new(lease: pool::Span) -> Result<Self, consume::Error> {
        Ok(Self {
            lease: B::Format::try_reset(lease)?,
        })
    }

    pub fn finish(self) -> Finished<B> {
        Finished {
            storage: self.lease,
        }
    }
}

#[doc(hidden)]
pub trait Block: Sized {
    type Format: Format;
    const PREFIX: &'static [u8] = Self::Format::PREFIX;

    fn from(storage: Finished<Self>) -> Self;

    fn into_bytes(self) -> Bytes;
}

impl Block for Fields {
    type Format = pool::Field<{ Tag::PREFIX_LEN }>;

    fn from(storage: Finished<Self>) -> Self {
        Self {
            storage: storage.storage.into_span().freeze(),
        }
    }

    fn into_bytes(self) -> Bytes {
        self.storage.into()
    }
}

const _: () = assert!(mem::size_of::<Finished<Decoded>>() == mem::size_of::<Frozen>());

#[derive(Default)]
#[doc(hidden)]
pub struct Scratch {
    pub(in crate::field::metadata) authority: Vec<u8>,
    pub(in crate::field::metadata) indexing: field::Indexing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum Error {
    Capacity { current: usize, additional: usize },
    Reserve(collections::TryReserveError),
}

pub(in crate::field::metadata) fn try_reserve(buf: &mut Vec<u8>, add: usize) -> Result<(), Error> {
    let current = buf.len();
    if current
        .checked_add(add)
        .is_none_or(|total| total > u32::MAX as usize)
    {
        return Err(Error::Capacity {
            current,
            additional: add,
        });
    }
    buf.try_reserve(add).map_err(Error::Reserve)
}

impl Scratch {
    pub fn clear(&mut self) {
        self.authority.clear();
        self.indexing = field::Indexing::Allowed;
    }

    pub fn authority(&self) -> &[u8] {
        &self.authority
    }

    pub(in crate::field::metadata) fn try_replace(
        &mut self,
        value: record::Span<'_>,
        indexing: field::Indexing,
    ) -> Result<(), Error> {
        let (first, second) = value.parts();
        let needed = value.len();
        if needed > u32::MAX as usize {
            let (current, added) = if first.len() > u32::MAX as usize {
                (0, first.len())
            } else {
                (first.len(), second.len())
            };
            return Err(Error::Capacity {
                current,
                additional: added,
            });
        }
        let buf = &mut self.authority;
        buf.try_reserve(needed.saturating_sub(buf.len()))
            .map_err(Error::Reserve)?;
        buf.clear();
        buf.extend_from_slice(first);
        if !second.is_empty() {
            buf.extend_from_slice(second);
        }
        self.indexing = indexing;
        Ok(())
    }
}

const _: () = assert!(mem::size_of::<Scratch>() == 4 * mem::size_of::<usize>());
