use o3::{
    alloc,
    depot::map::{keyed::PlaneError, ledger},
};

use crate::http::payload::compress::dynamic::{hash, insert, mode, table};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Error {
    Capacity {
        actual: usize,
        maximum: usize,
    },
    Bytes {
        data: usize,
        arenas: usize,
        maximum: usize,
    },
    Ledger {
        entries: usize,
        width: usize,
        maximum: usize,
    },
    Prefix {
        ledger: usize,
        indexed: usize,
        maximum: usize,
    },
    Arena {
        prefix: usize,
        bytes: usize,
        maximum: usize,
    },
    Resident {
        bytes: usize,
        cause: alloc::Error,
    },
}

#[derive(Copy, Clone)]
pub struct Plan<M: mode::Kind = mode::Staged>(ledger::Plan<M>);

impl From<ledger::PlanError> for Error {
    fn from(error: ledger::PlanError) -> Self {
        let maximum = u32::MAX as usize;
        match error {
            ledger::PlanError::Capacity { actual, maximum } => Self::Capacity { actual, maximum },
            ledger::PlanError::Bytes {
                data,
                arenas,
                maximum,
            } => Self::Bytes {
                data,
                arenas,
                maximum,
            },
            ledger::PlanError::Plan(error) => match error {
                PlaneError::Records { entries, width } => Self::Ledger {
                    entries,
                    width,
                    maximum,
                },
                PlaneError::IndexEnd { start, len } => Self::Prefix {
                    ledger: start,
                    indexed: len,
                    maximum,
                },
                PlaneError::DataEnd { start, len } => Self::Arena {
                    prefix: start,
                    bytes: len,
                    maximum,
                },
                PlaneError::Resident { bytes, cause } => Self::Resident {
                    bytes,
                    cause: cause.into(),
                },
            },
        }
    }
}

impl<M: mode::Kind> Plan<M> {
    pub fn new(capacity: usize) -> Result<Self, Error> {
        Ok(Self(ledger::Plan::try_new(capacity)?))
    }

    pub const fn capacity(self) -> usize {
        self.0.capacity()
    }
}

impl Plan<mode::Direct> {
    pub fn try_table(
        self,
        limit: usize,
        seed: hash::Seed,
    ) -> Result<table::Table<mode::Direct>, alloc::Error> {
        let storage = self.0.try_allocate(limit, seed)?;
        Ok(table::Table { storage })
    }
}

impl Plan<mode::Staged> {
    pub fn try_table(self, limit: usize) -> Result<table::Table<mode::Staged>, alloc::Error> {
        let storage = self.0.try_allocate(limit, insert::State::default())?;
        Ok(table::Table { storage })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pair {
    Encoder { requested: usize, error: Error },
    Decoder { requested: usize, error: Error },
}

#[derive(Clone, Copy)]
pub struct Plans {
    pub encoder: Plan<mode::Direct>,
    pub decoder: Plan<mode::Staged>,
}

impl Plans {
    pub fn new(encoder: usize, decoder: usize) -> Result<Self, Pair> {
        let direct = Plan::<mode::Direct>::new(encoder).map_err(|error| Pair::Encoder {
            requested: encoder,
            error,
        })?;
        let staged = Plan::<mode::Staged>::new(decoder).map_err(|error| Pair::Decoder {
            requested: decoder,
            error,
        })?;
        Ok(Self {
            encoder: direct,
            decoder: staged,
        })
    }
}

const _: () = assert!(core::mem::size_of::<Error>() == 4 * core::mem::size_of::<usize>());
