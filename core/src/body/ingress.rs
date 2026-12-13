use core::{mem, num};
use std::collections;

use o3::{
    alloc,
    buffer::{hold::ranges, segments::assembly, storage},
};

pub(in crate::body) const PAGE: num::NonZero<usize> =
    num::NonZero::<usize>::MIN.saturating_add(16 * 1024 - 1);
pub const PAGE_BYTES: usize = PAGE.get();

#[derive(Debug)]
pub enum Error {
    Storage(storage::AllocError),
    Assembly(assembly::Error),
    Ranges(ranges::Error<u16>),
    Metadata(alloc::Error),
    Reserve(collections::TryReserveError),
}

impl From<alloc::Error> for Error {
    fn from(error: alloc::Error) -> Self {
        Self::Metadata(error)
    }
}

impl From<assembly::Error> for Error {
    fn from(error: assembly::Error) -> Self {
        Self::Assembly(error)
    }
}

impl From<ranges::Error<u16>> for Error {
    fn from(error: ranges::Error<u16>) -> Self {
        Self::Ranges(error)
    }
}

impl From<collections::TryReserveError> for Error {
    fn from(error: collections::TryReserveError) -> Self {
        Self::Reserve(error)
    }
}

#[derive(Default)]
pub struct Ranges(pub(super) Vec<(u16, u16)>);

pub const MAX_CHUNK_PAYLOAD_RANGES: usize = 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Boundary {
    More,
    End,
}

const _: () = {
    assert!(mem::size_of::<Boundary>() == mem::size_of::<bool>());
    assert!(mem::align_of::<Boundary>() == mem::align_of::<bool>());
};

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum Shape {
    Flat,
    Segmented,
}
