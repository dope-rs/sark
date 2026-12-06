use core::mem;

use o3::{alloc, buffer::write::consume};
use sark_http::{
    field::metadata::hpack::huffman::source,
    payload::compress::dynamic::table::delta::{self, buffer},
};

use crate::qpack::dynamics;

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Error {
    Allocation(alloc::Error),
    Huffman(source::Overflow),
    Buffer(buffer::Error),
    Delta(delta::Fault),
    Capacity {
        left: usize,
        right: usize,
    },
    FieldCapacity {
        required: usize,
        limit: usize,
    },
    FieldSection {
        remaining: u64,
        name: usize,
        value: usize,
    },
    ConnectDisabled,
    Table(dynamics::Capacity),
    WireWrite {
        expected: usize,
        written: usize,
        additional: usize,
    },
    WireLength {
        expected: usize,
        actual: usize,
    },
}

impl From<dynamics::Capacity> for Error {
    fn from(error: dynamics::Capacity) -> Self {
        Self::Table(error)
    }
}

impl From<alloc::Error> for Error {
    fn from(error: alloc::Error) -> Self {
        Self::Allocation(error)
    }
}

impl From<source::Overflow> for Error {
    fn from(error: source::Overflow) -> Self {
        Self::Huffman(error)
    }
}

impl From<buffer::Error> for Error {
    fn from(error: buffer::Error) -> Self {
        Self::Buffer(error)
    }
}

impl Error {
    pub(crate) fn wire(expected: usize, error: consume::Error) -> Self {
        let (required, room) = error.into_parts();
        Self::WireWrite {
            expected,
            written: expected - room,
            additional: required.get(),
        }
    }

    pub(crate) fn length(error: consume::Error) -> Self {
        let (expected, actual) = error.into_parts();
        Self::WireLength {
            expected: expected.get(),
            actual,
        }
    }
}

const _: () = assert!(mem::size_of::<Error>() == 4 * mem::size_of::<usize>());
