use o3::{
    alloc,
    depot::{capacity, heap},
};
use sark_core::manifold::schedule::seat;
use std::num;

#[derive(Debug)]
pub enum Error {
    Storage(alloc::Error),
    Deadlines(heap::Error),
    Connections {
        capacity: num::NonZero<u32>,
    },
    Extent {
        requested: capacity::Count,
        capacity: usize,
    },
}

impl From<seat::Build> for Error {
    fn from(error: seat::Build) -> Self {
        match error {
            seat::Build::Storage(cause) => Self::Storage(cause),
            seat::Build::Deadlines(cause) => Self::Deadlines(cause),
        }
    }
}
