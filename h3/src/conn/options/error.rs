use dope::core::Errno;
use o3::{alloc, buffer::pool, depot::heap::packed};
use sark_core::http::payload::compress::dynamic::plan;
use sark_core::manifold::lane::limits;

use crate::{
    conn::options::{Cause, Resource},
    qpack,
};

#[derive(Clone, Debug)]
pub enum Error {
    Entropy(Errno),
    Limit(limits::Bound<Resource>),
    Capacity {
        resource: Resource,
        requested: usize,
        error: Cause,
    },
    Exceeds {
        resource: Resource,
        actual: usize,
        limit: Resource,
        maximum: usize,
    },
    Tables(plan::Pair),
    SectionPlane {
        offset: usize,
        capacity: usize,
        width: usize,
    },
    SectionLength {
        len: usize,
    },
    SectionOverflow(alloc::Overflow),
    Pool {
        slots: usize,
        capacity: usize,
        error: pool::LayoutError,
    },
    Qpack(qpack::Storage),
    Allocation(alloc::Error),
    Queue(alloc::Error),
}

impl From<limits::Bound<Resource>> for Error {
    fn from(error: limits::Bound<Resource>) -> Self {
        Self::Limit(error)
    }
}

impl From<alloc::Error> for Error {
    fn from(error: alloc::Error) -> Self {
        Self::Allocation(error)
    }
}

impl From<qpack::Storage> for Error {
    fn from(error: qpack::Storage) -> Self {
        Self::Qpack(error)
    }
}

impl From<packed::Error> for Error {
    fn from(error: packed::Error) -> Self {
        match error {
            packed::Error::Capacity(error) => {
                Resource::QpackSection.capacity(error.requested(), Cause::Depot(error))
            }
            packed::Error::Plane {
                offset,
                capacity,
                width,
            } => Self::SectionPlane {
                offset,
                capacity,
                width,
            },
            packed::Error::Length { len } => Self::SectionLength { len },
            packed::Error::Overflow(error) => Self::SectionOverflow(error),
        }
    }
}
