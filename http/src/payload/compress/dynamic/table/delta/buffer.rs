use o3::alloc::{self, tail};
use std::{alloc::Layout, mem};

use crate::payload::compress::dynamic::table::{self, delta};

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
    pub(super) data: usize,
    pub(super) cells: u32,
    pub(super) len: u32,
    pub(super) used: u32,
    pub(super) bytes: u32,
    pub(super) entries: u32,
    pub(super) change: delta::Change,
}

pub struct Storage {
    pub(super) block: tail::raw::Block<Header, mem::MaybeUninit<u8>>,
}

const ENTRIES: usize = 1 << 29;

impl Storage {
    pub fn try_new(bytes: usize, entries: usize) -> Result<Self, Error> {
        let maximum = u32::MAX as usize;
        if bytes > maximum {
            return Err(Error::Bytes {
                actual: bytes,
                maximum,
            });
        }
        if entries > ENTRIES {
            return Err(Error::Entries {
                actual: entries,
                maximum: ENTRIES,
            });
        }
        let width = mem::size_of::<delta::raw::Record>();
        let index = match entries.checked_mul(width) {
            Some(len) => len,
            None => return Err(Error::Records { entries, width }),
        };
        let cells = 2 * entries.max(1).next_power_of_two();
        let indexed = cells.saturating_mul(2 * mem::size_of::<Option<table::raw::Tip>>());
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
            data,
            cells: 2 * cells as u32,
            len: 0,
            used: 0,
            bytes: bytes as u32,
            entries: entries as u32,
            change: delta::Change::default(),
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
    assert!(mem::align_of::<Header>() >= mem::align_of::<Option<table::raw::Tip>>());
    assert!(
        mem::size_of::<delta::raw::Record>()
            .is_multiple_of(mem::align_of::<Option<table::raw::Tip>>())
    );
    assert!(mem::size_of::<Storage>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Error>() <= 5 * mem::size_of::<usize>());
};
