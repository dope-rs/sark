use crate::wire::recv::BODY_CAPACITY;
use core::convert::Infallible;
use o3::buffer::{bytes::window::Snapshot, storage, write::Sink};
use std::{mem, ops};

use sark_http::h1::switch::Kind;

mod reject;

pub use reject::Reject;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Operation {
    Prepare,
    Append,
    Switch(Kind),
    Task,
}

impl Operation {
    pub fn write(self, buffer: &mut Snapshot<BODY_CAPACITY>, bytes: &[u8]) -> Result<(), Reject> {
        buffer
            .write_slice(bytes)
            .map_err(|cause| self.reject(cause))
    }

    pub(crate) fn reject(self, error: storage::AllocError) -> Reject {
        match error {
            storage::AllocError::Capacity(cause) => Reject::Capacity {
                operation: self,
                cause,
            },
            storage::AllocError::Exhausted(cause) => Reject::Exhausted {
                operation: self,
                cause,
            },
        }
    }
}

pub enum Tail<H = ()> {
    Empty,
    Handoff { staged: H, range: ops::Range<usize> },
}

const _: () = {
    assert!(mem::size_of::<Tail>() == 3 * mem::size_of::<usize>());
    assert!(mem::align_of::<Tail>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Tail<Infallible>>() <= mem::size_of::<Tail<()>>());
};
