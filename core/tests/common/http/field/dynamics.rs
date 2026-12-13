use o3::{
    alloc,
    depot::map::ledger::{Capacity, Failure, WriteError},
};
use sark_core::http::{
    field::metadata::map::record::{Entry, Match},
    payload::compress::dynamic::{
        hash::Seed,
        insert, mode,
        plan::{self, Plan},
        table::{
            self,
            delta::{Draft, buffer},
        },
    },
};

pub const NAME: &[u8] = b"x";
pub const VALID: &[u8] = b"a";
pub const INVALID: &[u8] = b"a\0";
pub const SPACE: &[u8] = b" ";

#[derive(Debug)]
pub enum Error {
    Plan(plan::Error),
    Seed(dope_core::Errno),
    Alloc(alloc::Error),
    Store(buffer::Error),
    Begin(Capacity),
    Write(WriteError),
    Finish(insert::Error),
}

pub trait Insert: Sized {
    fn try_staged(capacity: usize) -> Result<Self, Error>;
    fn try_insert(&mut self, name: &[u8], value: &[u8]) -> Result<(), Error>;
}

impl Insert for table::Table<mode::Staged> {
    fn try_staged(capacity: usize) -> Result<Self, Error> {
        Plan::<mode::Staged>::new(capacity)
            .map_err(Error::Plan)?
            .try_table(capacity)
            .map_err(Error::Alloc)
    }

    fn try_insert(&mut self, name: &[u8], value: &[u8]) -> Result<(), Error> {
        let mut writer = self.try_begin().map_err(Error::Begin)?;
        writer.push(name).map_err(Error::Write)?;
        let mut writer = writer
            .finish()
            .map_err(|rejected| Error::Finish(rejected.discard()))?;
        writer.push(value).map_err(Error::Write)?;
        writer.commit();
        Ok(())
    }
}

pub struct Direct {
    pub table: table::Table<mode::Direct>,
    pending: buffer::Storage,
}

impl Direct {
    pub fn try_new(capacity: usize, bytes: usize, entries: usize) -> Result<Self, Error> {
        let table = Plan::<mode::Direct>::new(capacity)
            .map_err(Error::Plan)?
            .try_table(capacity, Seed::try_acquire().map_err(Error::Seed)?)
            .map_err(Error::Alloc)?;
        let pending = buffer::Storage::try_new(bytes, entries).map_err(Error::Store)?;
        Ok(Self { table, pending })
    }

    pub fn draft(&mut self) -> Draft<'_> {
        Draft::new(&mut self.table, &mut self.pending)
    }

    pub fn find(&mut self, name: &[u8], value: &[u8]) -> Match<usize> {
        let mut draft = self.draft();
        let found = draft.query(Entry::new(name, value)).both_index();
        draft.rollback();
        found
    }

    pub fn insert(&mut self, name: &[u8], value: &[u8]) -> Result<(), Failure> {
        let mut draft = self.draft();
        let outcome = draft.query(Entry::new(name, value)).try_insert::<true>();
        draft.finish().apply();
        outcome
    }
}
