mod overflow;

use o3::{
    alloc,
    depot::map::{keyed::PlaneError, ledger},
};
pub use overflow::Overflow;

use crate::payload::compress::dynamic::{hash, insert, mode, table};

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
    Footprint(Overflow),
}

/// Exact requested heap footprint of one or more dynamic tables.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Footprint {
    arena: usize,
    index: usize,
    tail: usize,
    resident: usize,
    allocations: usize,
}

impl Footprint {
    pub(super) const fn new(
        arena: usize,
        index: usize,
        tail: usize,
        resident: usize,
        count: usize,
    ) -> Self {
        Self {
            arena,
            index,
            tail,
            resident,
            allocations: count,
        }
    }

    pub const fn arena_bytes(self) -> usize {
        self.arena
    }

    pub const fn index_bytes(self) -> usize {
        self.index
    }

    pub const fn ledger_bytes(self) -> usize {
        self.tail - self.arena - self.index
    }

    pub const fn tail_bytes(self) -> usize {
        self.tail
    }

    pub const fn resident(self) -> usize {
        self.resident
    }

    pub const fn allocations(self) -> usize {
        self.allocations
    }

    pub fn checked_add(self, other: Self) -> Result<Self, Error> {
        let arena =
            self.arena
                .checked_add(other.arena)
                .ok_or(Error::Footprint(Overflow::Arena {
                    left: self.arena,
                    right: other.arena,
                }))?;
        let index =
            self.index
                .checked_add(other.index)
                .ok_or(Error::Footprint(Overflow::Index {
                    left: self.index,
                    right: other.index,
                }))?;
        let tail = self
            .tail
            .checked_add(other.tail)
            .ok_or(Error::Footprint(Overflow::Tail {
                left: self.tail,
                right: other.tail,
            }))?;
        let resident = self
            .resident
            .checked_add(other.resident)
            .ok_or(Error::Footprint(Overflow::Resident {
                left: self.resident,
                right: other.resident,
            }))?;
        let count = self
            .allocations
            .checked_add(other.allocations)
            .ok_or(Error::Footprint(Overflow::Allocations {
                left: self.allocations,
                right: other.allocations,
            }))?;
        Ok(Self::new(arena, index, tail, resident, count))
    }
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

    pub const fn footprint(self) -> Footprint {
        Footprint::new(
            self.0.arena_bytes(),
            self.0.index_bytes(),
            self.0.tail_bytes(),
            self.0.size(),
            1,
        )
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
    Encoder {
        requested: usize,
        error: Error,
    },
    Decoder {
        requested: usize,
        error: Error,
    },
    Both {
        encoder: usize,
        decoder: usize,
        error: Error,
    },
}

#[derive(Clone, Copy)]
pub struct Plans {
    encoder: Plan<mode::Direct>,
    decoder: Plan<mode::Staged>,
    footprint: Footprint,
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
        let total = direct
            .footprint()
            .checked_add(staged.footprint())
            .map_err(|error| Pair::Both {
                encoder,
                decoder,
                error,
            })?;
        Ok(Self {
            encoder: direct,
            decoder: staged,
            footprint: total,
        })
    }

    pub const fn encoder(self) -> Plan<mode::Direct> {
        self.encoder
    }

    pub const fn decoder(self) -> Plan<mode::Staged> {
        self.decoder
    }

    pub const fn footprint(self) -> Footprint {
        self.footprint
    }
}

const _: () = assert!(core::mem::size_of::<Footprint>() == 5 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Error>() == 4 * core::mem::size_of::<usize>());
