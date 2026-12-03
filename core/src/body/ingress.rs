use core::{mem, num};
use std::collections;

use o3::{
    alloc,
    buffer::{
        hold::{self, ranges},
        resident, segments, storage,
    },
    mem::{Rejected, rc},
};
use ranges::retain;
use retain::Error::{Metadata, Retain};
use segments::assembly;
use storage::range;

pub(in crate::body) const PAGE: num::NonZero<usize> =
    num::NonZero::<usize>::MIN.saturating_add(16 * 1024 - 1);
pub const PAGE_BYTES: usize = PAGE.get();

#[derive(Debug)]
pub enum Error {
    Range(range::Error),
    Storage(storage::AllocError),
    Assembly(assembly::Error),
    Ranges(ranges::Error<u16>),
    Metadata(alloc::Error),
    Retain(rc::Error),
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

impl From<retain::Error> for Error {
    fn from(error: retain::Error) -> Self {
        match error {
            Metadata(error) => Self::Metadata(error),
            Retain(error) => Self::Retain(error),
        }
    }
}

pub enum Ranges {
    Inline {
        end: Option<u16>,
        spare: Vec<(u16, u16)>,
    },
    Heap(Vec<(u16, u16)>),
}

impl Default for Ranges {
    fn default() -> Self {
        Self::Inline {
            end: None,
            spare: Vec::new(),
        }
    }
}

impl Ranges {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Inline { end, .. } => usize::from(end.is_some()),
            Self::Heap(ranges) => ranges.len(),
        }
    }

    pub fn clear(&mut self) {
        let spare = match self {
            Self::Inline { spare, .. } | Self::Heap(spare) => spare,
        };
        spare.clear();
        *self = Self::Inline {
            end: None,
            spare: mem::take(spare),
        };
    }

    /// Records an ordered range from the same ingress page.
    /// Its private cursor starts each page at zero and stays within `PAGE_BYTES`.
    pub(super) fn push(&mut self, start: u16, end: u16) -> Result<(), Error> {
        if start == end {
            return Ok(());
        }
        match self {
            Self::Inline { end: first, spare } => match first {
                Some(first) => {
                    spare.try_reserve_exact(2).map_err(Error::Reserve)?;
                    spare.push((0, *first));
                    spare.push((start, end));
                    *self = Self::Heap(mem::take(spare));
                }
                None => *first = Some(end),
            },
            Self::Heap(ranges) => {
                ranges.try_reserve(1).map_err(Error::Reserve)?;
                ranges.push((start, end));
            }
        }
        Ok(())
    }

    pub(super) fn flush<'d>(
        &mut self,
        page: storage::Shared,
        retained: &mut Option<segments::raw::Data<'d>>,
    ) -> Result<(), Error> {
        let result = {
            let page = page;
            let result = match self {
                Self::Inline { end, .. } => match *end {
                    None => Ok(segments::raw::Data::new(storage::Shared::<
                        resident::State<'_>,
                    >::from(page))),
                    Some(end) => match page.project(0..usize::from(end)) {
                        Ok(part) => Ok(segments::raw::Data::new(storage::Shared::<
                            resident::State<'_>,
                        >::from(
                            part
                        ))),
                        Err(rejected) => Err(Error::Range(rejected.into_parts().1)),
                    },
                },
                Self::Heap(ranges) => hold::raw::Set::try_new(&page, ranges, page.len())
                    .map_err(|rejected| Error::Ranges(rejected.into_parts().1))
                    .and_then(|parts| parts.try_retain().map_err(Error::from)),
            };
            self.clear();
            result
        };
        if let Some(source) = result? {
            segments::raw::Data::try_extend(retained, source).map_err(Rejected::discard)?;
        }
        Ok(())
    }
}

pub const MAX_CHUNK_PAYLOAD_RANGES: usize = 1024;

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum Shape {
    Flat,
    Segmented,
}
