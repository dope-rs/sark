use o3::{
    alloc,
    depot::map::ledger::{Capacity, Failure, WriteError},
};
use sark_http::{
    field::metadata::map::record::{Entry, Match},
    payload::compress::dynamic::{
        ENTRY_OVERHEAD,
        hash::Seed,
        insert, mode,
        plan::{self, Plan},
        table::{
            self,
            delta::{Draft, buffer::Storage},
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

pub trait Direct: Sized {
    fn try_direct(capacity: usize) -> Result<Self, Error>;
    fn find(&mut self, pending: &mut Storage, name: &[u8], value: &[u8]) -> Match<usize>;
    fn insert(&mut self, pending: &mut Storage, name: &[u8], value: &[u8]) -> Result<(), Failure>;
}

impl Direct for table::Table<mode::Direct> {
    fn try_direct(capacity: usize) -> Result<Self, Error> {
        Plan::<mode::Direct>::new(capacity)
            .map_err(Error::Plan)?
            .try_table(capacity, Seed::try_acquire().map_err(Error::Seed)?)
            .map_err(Error::Alloc)
    }

    fn find(&mut self, pending: &mut Storage, name: &[u8], value: &[u8]) -> Match<usize> {
        let mut draft = Draft::new(self, pending);
        let found = draft.query(Entry::new(name, value)).both_index();
        draft.rollback();
        found
    }

    fn insert(&mut self, pending: &mut Storage, name: &[u8], value: &[u8]) -> Result<(), Failure> {
        let mut draft = Draft::new(self, pending);
        let outcome = draft.query(Entry::new(name, value)).try_insert::<true>();
        draft.finish().apply();
        outcome
    }
}

pub trait Model {
    fn trim(&mut self, limit: usize, incoming: usize);
    fn size(&self) -> usize;
}

impl Model for Vec<(Vec<u8>, Vec<u8>)> {
    fn trim(&mut self, limit: usize, incoming: usize) {
        let mut size = self.size();
        while size.saturating_add(incoming) > limit
            && let Some((name, value)) = self.pop()
        {
            size -= ENTRY_OVERHEAD + name.len() + value.len();
        }
    }

    fn size(&self) -> usize {
        self.iter()
            .map(|(name, value)| ENTRY_OVERHEAD + name.len() + value.len())
            .sum()
    }
}
