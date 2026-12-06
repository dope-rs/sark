use std::{convert::Infallible, mem};

use crate::route::Reject;
use dope_core::{
    driver::schedule::{ready::task, sequence},
    executor::task::storage::fixed::schedule::queue,
};

#[derive(Debug)]
pub enum Error<E> {
    Admission(E),
    Sequence(sequence::Exhausted),
    Unsupported,
}

const _: () = assert!(mem::size_of::<Error<Infallible>>() == 1);

impl<E: Into<Reject>> From<Error<E>> for Reject {
    fn from(error: Error<E>) -> Self {
        match error {
            Error::Admission(cause) => cause.into(),
            Error::Sequence(_) => Self::Unavailable,
            Error::Unsupported => Self::Internal,
        }
    }
}

impl<T: Copy> From<queue::Error<T>> for Reject {
    fn from(cause: queue::Error<T>) -> Self {
        match cause {
            queue::Error::Task(task::Error::Capacity { .. }) | queue::Error::IdentityExhausted => {
                Self::Unavailable
            }
            queue::Error::Task(task::Error::ParentStale | task::Error::WakeHopCeiling { .. })
            | queue::Error::Owner(
                queue::OwnerError::Foreign { .. } | queue::OwnerError::Stale { .. },
            ) => Self::Internal,
        }
    }
}
