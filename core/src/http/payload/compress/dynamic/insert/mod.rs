use o3::depot::map::ledger;

use crate::http::field::metadata::block;

mod draft;
pub mod stages;
pub mod write;
mod writer;

pub use draft::Draft;
pub use writer::Writer;

#[derive(Default)]
pub struct State {
    name: block::Scan,
    value: block::Value,
    proof: block::Name,
}

impl State {
    fn flags(&self) -> u8 {
        super::Whole::from_value(self.proof, self.value).compact()
    }

    fn scan<S: write::Phase>(&mut self) -> &mut S {
        S::scan(&mut self.name, &mut self.value)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Capacity { required: usize, limit: usize },
    Index { index: usize, len: usize },
    Name { actual: usize, limit: usize },
    Range(ledger::Range),
}

impl From<ledger::Capacity> for Error {
    fn from(ledger::Capacity { required, limit }: ledger::Capacity) -> Self {
        Self::Capacity { required, limit }
    }
}

impl From<ledger::Index> for Error {
    fn from(ledger::Index { index, len }: ledger::Index) -> Self {
        Self::Index { index, len }
    }
}

impl From<ledger::Prefix> for Error {
    fn from(ledger::Prefix { actual, limit }: ledger::Prefix) -> Self {
        Self::Name { actual, limit }
    }
}

impl From<ledger::CopyError> for Error {
    fn from(error: ledger::CopyError) -> Self {
        match error {
            ledger::CopyError::Capacity(error) => error.into(),
            ledger::CopyError::Index(error) => error.into(),
        }
    }
}

impl From<ledger::ReplaceError> for Error {
    fn from(error: ledger::ReplaceError) -> Self {
        match error {
            ledger::ReplaceError::Capacity(error) => error.into(),
            ledger::ReplaceError::Prefix(error) => error.into(),
        }
    }
}

const _: () = {
    assert!(size_of::<State>() == size_of::<u32>());
    assert!(size_of::<Error>() <= 3 * size_of::<usize>());
};
