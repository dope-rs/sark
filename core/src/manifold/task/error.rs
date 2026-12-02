use std::{convert::Infallible, mem};

use dope_core::driver::schedule::sequence;

#[derive(Debug)]
pub enum Error<E> {
    Admission(E),
    Sequence(sequence::Exhausted),
    Unsupported,
}

const _: () = assert!(mem::size_of::<Error<Infallible>>() == 1);

impl<T: Copy> Error<dope_core::executor::task::storage::fixed::schedule::queue::Error<T>> {
    pub fn rejection(&self) -> crate::route::Reject {
        use dope_core::{
            driver::schedule::ready::task, executor::task::storage::fixed::schedule::queue,
        };
        match self {
            Self::Admission(queue::Error::Task(task::Error::Capacity { .. }))
            | Self::Sequence(_) => crate::route::Reject::Unavailable,
            Self::Admission(
                queue::Error::Task(task::Error::ParentStale | task::Error::WakeHopCeiling { .. })
                | queue::Error::Owner(
                    queue::OwnerError::Foreign { .. } | queue::OwnerError::Stale { .. },
                ),
            )
            | Self::Unsupported => crate::route::Reject::Internal,
        }
    }
}
