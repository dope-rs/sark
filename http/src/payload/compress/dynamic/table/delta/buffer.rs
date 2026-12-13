use std::alloc::Layout;

use o3::{
    alloc,
    base::num::bounded,
    depot::map::{self, keyed, ledger},
};

use crate::payload::compress::dynamic::ENTRY_OVERHEAD;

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

impl From<keyed::PlaneError> for Error {
    fn from(error: keyed::PlaneError) -> Self {
        match error {
            keyed::PlaneError::Records { entries, width } => Self::Records { entries, width },
            keyed::PlaneError::IndexEnd { start, len } => Self::IndexEnd { start, len },
            keyed::PlaneError::DataEnd { start, len } => Self::DataEnd { start, len },
            keyed::PlaneError::Resident { bytes, cause } => Self::Resident { bytes, cause },
        }
    }
}

impl From<ledger::StoreError> for Error {
    fn from(error: ledger::StoreError) -> Self {
        match error {
            ledger::StoreError::Plan(cause) => cause.into(),
            ledger::StoreError::Allocation { layout, cause } => Self::Allocation {
                layout,
                cause: cause.into(),
            },
        }
    }
}

pub struct Storage(pub(super) ledger::Store);

const ENTRIES: u32 = 1 << 29;

impl Storage {
    pub fn try_new(bytes: usize, entries: usize) -> Result<Self, Error> {
        let maximum = u32::MAX as usize;
        if bytes > maximum {
            return Err(Error::Bytes {
                actual: bytes,
                maximum,
            });
        }
        let Some(count) = bounded::raw::U32::<0, ENTRIES>::from_usize(entries) else {
            return Err(Error::Entries {
                actual: entries,
                maximum: ENTRIES as usize,
            });
        };
        let plan = map::Plan::from_bounded(count);
        Ok(Self(ledger::Store::try_new(plan, bytes as u32)?))
    }

    pub fn limits(&self) -> (usize, usize) {
        let (rows, bytes) = self.0.limits();
        (bytes, rows)
    }

    pub fn clear(&mut self) {
        self.0.clear();
    }
}

const _: () = {
    assert!(ledger::Store::WIDTH == ENTRY_OVERHEAD);
    assert!(size_of::<Storage>() == size_of::<usize>());
    assert!(size_of::<Error>() <= 5 * size_of::<usize>());
};
