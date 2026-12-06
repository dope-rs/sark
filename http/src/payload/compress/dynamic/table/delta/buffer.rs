use o3::alloc::{self, tail};
use std::{alloc::Layout, mem, ops::Range};

use crate::payload::compress::dynamic::{
    hash,
    index::{self, Search, State},
    table::delta,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Bytes {
        actual: usize,
        maximum: usize,
    },
    Entries {
        actual: usize,
        maximum: usize,
    },
    Index {
        entries: usize,
        cause: index::Error,
    },
    Records {
        entries: usize,
        width: usize,
    },
    IndexEnd {
        start: usize,
        len: usize,
    },
    DataEnd {
        start: usize,
        len: usize,
    },
    Resident {
        bytes: usize,
        cause: alloc::Overflow,
    },
    Allocation {
        layout: Layout,
        cause: alloc::Error,
    },
}

pub(super) struct Header {
    pub(super) indices: Range<usize>,
    pub(super) index: State,
    pub(super) len: u32,
    pub(super) used: u32,
    pub(super) bytes: u32,
    pub(super) entries: u32,
}

pub struct Storage {
    pub(super) block: tail::raw::Block<Header, mem::MaybeUninit<u8>>,
}

impl Storage {
    pub fn try_new(bytes: usize, entries: usize) -> Result<Self, Error> {
        let maximum = u32::MAX as usize;
        if bytes > maximum {
            return Err(Error::Bytes {
                actual: bytes,
                maximum,
            });
        }
        if entries > maximum {
            return Err(Error::Entries {
                actual: entries,
                maximum,
            });
        }
        let (state, indexed) = match index::State::new(entries, 0) {
            Ok(index) => index,
            Err(cause) => return Err(Error::Index { entries, cause }),
        };
        let width = mem::size_of::<delta::raw::Record>();
        let index = match entries.checked_mul(width) {
            Some(len) => len,
            None => return Err(Error::Records { entries, width }),
        };
        let data = match index.checked_add(indexed) {
            Some(end) => end,
            None => {
                return Err(Error::IndexEnd {
                    start: index,
                    len: indexed,
                });
            }
        };
        let size = match data.checked_add(bytes) {
            Some(end) => end,
            None => {
                return Err(Error::DataEnd {
                    start: data,
                    len: bytes,
                });
            }
        };
        let backing =
            tail::Plan::try_new(size).map_err(|cause| Error::Resident { bytes: size, cause })?;
        let memory = backing.try_allocate().map_err(|cause| Error::Allocation {
            layout: backing.layout(),
            cause: cause.into(),
        })?;
        let block = memory.init(Header {
            indices: index..data,
            index: state,
            len: 0,
            used: 0,
            bytes: bytes as u32,
            entries: entries as u32,
        });
        let mut storage = Self { block };
        delta::raw::initialize(&mut storage);
        Ok(storage)
    }

    pub fn limits(&self) -> (usize, usize) {
        let head = self.header();
        (head.bytes as usize, head.entries as usize)
    }

    pub(super) fn len(&self) -> usize {
        self.header().len as usize
    }

    pub(super) fn exact(
        &self,
        probe: hash::Probe<'_>,
        oldest: usize,
    ) -> impl Iterator<Item = usize> {
        let field = probe.field();
        Search::new(
            self,
            [field.name, field.value],
            self.len().saturating_sub(oldest),
        )
        .matches(probe.digest().exact())
    }

    pub(super) fn needle(
        &self,
        needle: hash::Needle<'_>,
        oldest: usize,
    ) -> impl Iterator<Item = usize> {
        Search::new(self, [needle.name()], self.len().saturating_sub(oldest)).matches(needle.hash())
    }

    pub fn clear(&mut self) {
        if self.header().len != 0 {
            delta::raw::clear(self);
        }
    }

    pub(super) fn header(&self) -> &Header {
        tail::raw::View::new(&self.block).header()
    }
}

const _: () = {
    assert!(!mem::needs_drop::<delta::raw::Record>());
    assert!(mem::align_of::<Header>() >= mem::align_of::<delta::raw::Record>());
    assert!(mem::size_of::<Storage>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Error>() <= 5 * mem::size_of::<usize>());
};
