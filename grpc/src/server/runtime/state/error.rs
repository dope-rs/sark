use o3::{alloc, depot::capacity};
use std::num;

#[derive(Debug)]
pub enum Error {
    Storage(alloc::Error),
    Connections {
        capacity: num::NonZero<u32>,
    },
    Extent {
        requested: capacity::Count,
        capacity: usize,
    },
}
