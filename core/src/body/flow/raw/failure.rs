use crate::route::Reject;
use core::{convert::Infallible, fmt::Debug};
use o3::{
    alloc,
    buffer::{segments, storage},
};
use sark_json::{parsing, segment};
use segments::assembly;

pub trait Failure: Debug {
    fn reject(&self) -> Reject;
}

impl Failure for Infallible {
    fn reject(&self) -> Reject {
        match *self {}
    }
}

impl Failure for assembly::Error {
    fn reject(&self) -> Reject {
        use assembly::Error;
        match self {
            Error::Metadata(alloc::Error::Exhausted)
            | Error::Nodes {
                allocation: alloc::Error::Exhausted,
                ..
            }
            | Error::Descriptors {
                allocation: alloc::Error::Exhausted,
                ..
            } => Reject::Unavailable,
            Error::Metadata(alloc::Error::Overflow)
            | Error::Nodes {
                allocation: alloc::Error::Overflow,
                ..
            }
            | Error::Descriptors {
                allocation: alloc::Error::Overflow,
                ..
            }
            | Error::Total(_) => Reject::Internal,
        }
    }
}

impl Failure for segments::Error {
    fn reject(&self) -> Reject {
        match self {
            segments::Error::SegmentCapacity(_)
            | segments::Error::ChainCapacity(_)
            | segments::Error::Retain(_) => Reject::PayloadTooLarge,
            segments::Error::Count(_)
            | segments::Error::Logical(_)
            | segments::Error::Resident(_)
            | segments::Error::Boundary(_) => Reject::Internal,
        }
    }
}

impl Failure for storage::AllocError {
    fn reject(&self) -> Reject {
        match self {
            storage::AllocError::Capacity(_) => Reject::Internal,
            storage::AllocError::Exhausted(_) => Reject::Unavailable,
            storage::AllocError::Budget(error) => match *error {},
        }
    }
}

impl Failure for parsing::Error<'_> {
    fn reject(&self) -> Reject {
        use parsing::Error::{Missing, Parse};
        use sark_json::{Error, Storage};
        match self {
            Missing(_) => Reject::BadRequest,
            Parse(Error::Invalid | Error::Depth | Error::Token(_)) => Reject::BadRequest,
            Parse(
                Error::Storage(Storage::Exhausted(_))
                | Error::Allocation(alloc::Error::Exhausted)
                | Error::Exhausted(_)
                | Error::Retain(_),
            ) => Reject::Unavailable,
            Parse(
                Error::Storage(Storage::Capacity(_))
                | Error::Allocation(alloc::Error::Overflow)
                | Error::InputLength { .. }
                | Error::InputSegments { .. }
                | Error::OutputLength(_),
            ) => Reject::Internal,
        }
    }
}

impl Failure for alloc::Error {
    fn reject(&self) -> Reject {
        match self {
            alloc::Error::Exhausted => Reject::Unavailable,
            alloc::Error::Overflow => Reject::Internal,
        }
    }
}

impl Failure for segment::PushError {
    fn reject(&self) -> Reject {
        use segment::PushError;
        match self {
            PushError::Complete | PushError::Length { .. } | PushError::Segments { .. } => {
                Reject::BadRequest
            }
            PushError::Allocation(error) => error.reject(),
        }
    }
}
