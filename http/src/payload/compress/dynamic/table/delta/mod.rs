use crate::payload::compress::dynamic::{ENTRY_OVERHEAD, hash, mode, table, table::state::Size};

pub mod buffer;
mod draft;
mod query;
pub mod raw;

pub use draft::Draft;
pub use query::Query;

/// Location of an entry in a transaction's prospective table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Position {
    /// An entry in the committed table, addressed by its current relative index.
    Base(usize),
    /// An entry in this transaction, addressed by insertion order.
    Staged(usize),
}

impl Position {
    fn is_older(self, oldest: Self) -> bool {
        match (self, oldest) {
            (Self::Base(relative), Self::Base(bound)) => relative > bound,
            (Self::Base(_), Self::Staged(_)) => true,
            (Self::Staged(_), Self::Base(_)) => false,
            (Self::Staged(ordinal), Self::Staged(bound)) => ordinal < bound,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    Length { name: usize, value: usize },
    Capacity { required: usize, limit: usize },
    Name { actual: usize, limit: usize },
    Entries { len: usize, limit: usize },
    Bytes { required: usize, limit: usize },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Insert(Failure),
    Eviction(Position),
}

impl From<Failure> for Error {
    fn from(failure: Failure) -> Self {
        Self::Insert(failure)
    }
}

#[derive(Clone, Copy, Default)]
struct Change {
    size: usize,
    base: u32,
    staged: u32,
}

struct Insertion<'a> {
    probe: &'a hash::Probe<'a>,
    size: Size,
}

impl Change {
    fn new(table: &table::Table<mode::Direct>, pending: &mut buffer::Storage) -> Self {
        pending.clear();
        Self {
            size: table.current_size(),
            base: 0,
            staged: 0,
        }
    }

    /// Returns the entry's relative index in the prospective table.
    fn relative(&self, pending: &buffer::Storage, relative: usize) -> Option<usize> {
        pending
            .len()
            .checked_sub(self.staged as usize)?
            .checked_add(relative)
    }

    fn base_len(&self, table: &table::Table<mode::Direct>) -> usize {
        table.entry_count().saturating_sub(self.base as usize)
    }
}

impl<'a> Insertion<'a> {
    fn new(probe: &'a hash::Probe<'a>, limit: usize) -> Result<(Self, usize), Failure> {
        let field = probe.field();
        let name = field.name.len();
        let value = field.value.len();
        let Some(data) = name.checked_add(value) else {
            return Err(Failure::Length { name, value });
        };
        let Some(size) = data.checked_add(ENTRY_OVERHEAD) else {
            return Err(Failure::Length { name, value });
        };
        let Some(room) = limit.checked_sub(size) else {
            return Err(Failure::Capacity {
                required: size,
                limit,
            });
        };
        Ok((
            Self {
                probe,
                size: Size::from_data(data as u32),
            },
            room,
        ))
    }
}

impl Change {
    fn added(mut self, size: Size) -> Self {
        self.size += size.get();
        self
    }

    fn evict(
        mut self,
        table: &table::Table<mode::Direct>,
        records: &buffer::Storage,
        room: usize,
    ) -> Self {
        while self.size > room {
            raw::evict_one(&mut self, table, records);
        }
        self
    }

    fn try_evict(
        mut self,
        table: &table::Table<mode::Direct>,
        records: &buffer::Storage,
        room: usize,
        oldest: Position,
    ) -> Result<Self, Error> {
        while self.size > room {
            let position = raw::evict_one(&mut self, table, records);
            if !position.is_older(oldest) {
                return Err(Error::Eviction(position));
            }
        }
        Ok(self)
    }
}

const _: () = {
    assert!(core::mem::size_of::<Change>() == 2 * core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Failure>() == 3 * core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Error>() == 3 * core::mem::size_of::<usize>());
};
