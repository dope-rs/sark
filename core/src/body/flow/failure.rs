use crate::json::{parsing, segment};
use crate::route::Reject;
use core::{convert::Infallible, fmt::Debug};
use o3::{
    alloc,
    buffer::{segments, storage::AllocError},
};
use segments::assembly;

pub trait Failure: Debug {
    fn reject(&self) -> Reject;
}

impl Failure for Infallible {
    fn reject(&self) -> Reject {
        match *self {}
    }
}

impl Failure for segments::raw::JoinError {
    fn reject(&self) -> Reject {
        match self {
            Self::Foreign => Reject::Internal,
            Self::Segments(error) => error.reject(),
        }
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
            segments::Error::SegmentCap(_)
            | segments::Error::ChainCap(_)
            | segments::Error::Retain(_) => Reject::PayloadTooLarge,
            segments::Error::Count(_)
            | segments::Error::Logical(_)
            | segments::Error::Resident(_)
            | segments::Error::Boundary(_) => Reject::Internal,
        }
    }
}

impl Failure for AllocError {
    fn reject(&self) -> Reject {
        match self {
            AllocError::Capacity(_) => Reject::Internal,
            AllocError::Alloc(_) => Reject::Unavailable,
        }
    }
}

impl Failure for parsing::Error<'_> {
    fn reject(&self) -> Reject {
        use crate::json::Error;
        use parsing::Error::{Missing, Parse};
        match self {
            Missing(_) => Reject::BadRequest,
            Parse(Error::Invalid | Error::Depth | Error::Token(_)) => Reject::BadRequest,
            Parse(Error::Storage(error)) => error.reject(),
            Parse(Error::Allocation(error)) => error.reject(),
            Parse(Error::Exhausted(_) | Error::Retain(_)) => Reject::Unavailable,
            Parse(
                Error::InputLength { .. } | Error::InputSegments { .. } | Error::OutputLength(_),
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
