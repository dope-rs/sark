use std::mem;

use buffer::{
    segments::{self, source},
    storage,
    write::consume,
};
use o3::{alloc, buffer, mem::rc};

use crate::reply::detach::{Part, Parts};

/// Exact failure while detaching a response from its driver lifetime.
#[derive(Debug)]
pub enum Error {
    Retain {
        part: Part,
        cause: rc::Error,
    },
    Overflow {
        part: Part,
        current: usize,
        added: usize,
    },
    StorageCapacity {
        parts: Parts,
        cause: consume::Error,
    },
    StorageExhausted {
        parts: Parts,
        requested: usize,
        cause: alloc::Exhausted,
    },
    Metadata {
        segments: segments::Count,
        cause: alloc::Error,
    },
    Partition {
        part: Part,
        offset: usize,
        requested: usize,
        capacity: usize,
    },
    MetadataCommit {
        segment: segments::Count,
        cause: segments::Error,
    },
}

impl Error {
    pub(in crate::reply) fn storage(
        parts: Parts,
        requested: usize,
        cause: storage::AllocError,
    ) -> Self {
        match cause {
            storage::AllocError::Capacity(cause) => Self::StorageCapacity { parts, cause },
            storage::AllocError::Exhausted(cause) => Self::StorageExhausted {
                parts,
                requested,
                cause,
            },
        }
    }

    pub(crate) fn copy(part: Part, cause: source::CopyError) -> Self {
        match cause {
            source::CopyError::Retain(cause) => Self::Retain { part, cause },
            source::CopyError::Partition {
                offset,
                requested,
                capacity,
            } => Self::Partition {
                part,
                offset,
                requested,
                capacity,
            },
        }
    }

    pub(in crate::reply) fn body(cause: source::DetachError) -> Self {
        match cause {
            source::DetachError::Copy(cause) => Self::copy(Part::Body, cause),
            source::DetachError::Resident { segment, cause } => Self::MetadataCommit {
                segment,
                cause: segments::Error::Resident(cause),
            },
        }
    }
}

const _: () = assert!(mem::size_of::<Error>() == 4 * mem::size_of::<usize>());
