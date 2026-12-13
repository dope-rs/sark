use o3::{
    alloc,
    depot::{capacity, heap},
};
use sark_core::manifold::schedule::seat::Build;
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

impl From<Build> for Error {
    fn from(error: Build) -> Self {
        match error {
            Build::Storage(cause) => Self::Storage(cause),
            Build::Deadlines(cause) => Self::Deadlines(cause),
        }
    }
}
