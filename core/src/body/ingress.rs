use core::{mem, num};
use std::collections;

use o3::{
    alloc,
    buffer::{hold::ranges, resident, segments, storage, write::SpareExt as _},
    mem::rc,
};
use ranges::retain;
use retain::Error::{Metadata, Retain};
use sark_http::h1::chunk::Boundary;
use segments::assembly;
use storage::range;

use super::{admit, credit, Buffered, Codec, Receiving, PushError};

const PAGE: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(16 * 1024 - 1);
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

    /// Records an ordered same-page range from `Ingress::push_segment`.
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

    pub(super) fn flush<'d>(&mut self, page: storage::Shared) -> Result<segments::Source<'d>, Error> {
        let result = match self {
            Self::Inline { end, .. } => match *end {
                None => Ok(segments::Source::from(resident::Shared::from(page))),
                Some(end) => match page.project(0..usize::from(end)) {
                    Ok(part) => Ok(segments::Source::from(resident::Shared::from(part))),
                    Err(rejected) => Err(Error::Range(rejected.into_parts().1)),
                },
            },
            Self::Heap(ranges) => ranges::Set::try_new(&page, ranges, page.len())
                .map_err(|rejected| Error::Ranges(rejected.into_parts().1))
                .and_then(|parts| parts.try_retain().map_err(Error::from)),
        };
        self.clear();
        result
    }
}

pub const MAX_CHUNK_PAYLOAD_RANGES: usize = 1024;

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum Shape { Flat, Segmented }

pub struct Ingress<'d, C: Buffered<'d>> {
    retained: segments::Source<'d>,
    parts: C::Parts,
    staging: Option<storage::Owned>,
    page_parts: C::PageParts,
    segment_start: Option<u16>,
    shape: Shape,
}

pub struct Finished<'frame, 'd, C: Buffered<'d>> {
    source: &'frame mut Ingress<'d, C>,
}

impl<'frame, 'd, C: Buffered<'d>> Finished<'frame, 'd, C> {
    pub fn len(&self) -> usize { self.source.retained.len() }

    pub fn into_body<D: Codec<'d, Buffer = C, Parts = C::Parts>, B: admit::Extent>(
        self, track: admit::Track<admit::Finished, B>, scan: D::Scan,
    ) -> Result<super::Body<'d, D>, super::Error> {
        track.try_storage(self.source.retained.len())?;
        let source = mem::replace(&mut self.source.retained, segments::Source::EMPTY);
        let parts = mem::take(&mut self.source.parts);
        Ok(super::Body { source, len: track.len(), scan, parts })
    }
}

impl<'d, C: Buffered<'d>> Default for Ingress<'d, C> {
    fn default() -> Self {
        Self {
            retained: segments::Source::EMPTY,
            parts: C::Parts::default(),
            staging: None,
            page_parts: C::PageParts::default(),
            segment_start: None,
            shape: Shape::Flat,
        }
    }
}

impl<'d, C: Buffered<'d>> Ingress<'d, C> {
    pub fn retained_len(&self) -> usize { self.retained.len() + self.staging_len() }

    pub fn audit_chunks(&self) -> usize {
        const { assert!(usize::BITS >= u32::BITS) };
        let retained = C::measure(&self.retained, &self.parts).chunks().into_raw() as usize;
        retained + usize::from(self.staging.is_some())
    }

    /// # Safety
    /// Ranges and ingress belong to the same issuing root throughout the body.
    pub unsafe fn start(&mut self, ranges: &mut Ranges, shape: Shape) {
        self.retained = segments::Source::EMPTY;
        self.parts = C::Parts::default();
        self.staging = None;
        C::clear_ranges(&mut self.page_parts, ranges);
        self.segment_start = None;
        self.shape = shape;
    }

    /// # Safety
    /// Ranges is the unchanged companion issued by this ingress's root.
    pub unsafe fn push_flat(
        &mut self, ranges: &mut Ranges, part: &[u8], body_len: num::NonZero<usize>,
    ) -> Result<(), Error> {
        self.push_bytes(ranges, part, body_len.min(PAGE))
    }

    /// # Safety
    /// Ranges is the unchanged companion issued by this ingress's root.
    pub unsafe fn push_segment(
        &mut self, ranges: &mut Ranges, mut part: &[u8], boundary: Boundary,
    ) -> Result<(), Error> {
        if part.is_empty() { return Ok(()); }
        if self.segment_start.is_none()
            && C::range_count(&self.page_parts, ranges) == MAX_CHUNK_PAYLOAD_RANGES
            && let Shape::Segmented = self.shape
        {
            self.shape = Shape::Flat;
            C::clear_ranges(&mut self.page_parts, ranges);
        }
        if let Shape::Flat = self.shape {
            return self.push_bytes(ranges, part, PAGE);
        }
        let mut start = match self.segment_start.take() {
            Some(start) => start,
            None => self.staging_len() as u16,
        };
        while !part.is_empty() {
            if self.try_fill_page(&mut part, PAGE)? {
                C::push_range(&mut self.page_parts, ranges, start, PAGE_BYTES as u16)?;
                self.flush_page(ranges)?;
                start = 0;
            }
        }
        match boundary {
            Boundary::End => if let Some(page) = &self.staging {
                C::push_range(&mut self.page_parts, ranges, start, page.len() as u16)?;
            },
            Boundary::More => self.segment_start = Some(start),
        }
        Ok(())
    }

    fn push_bytes(&mut self, ranges: &mut Ranges, mut part: &[u8], capacity: num::NonZero<usize>) -> Result<(), Error> {
        while !part.is_empty() {
            if self.try_fill_page(&mut part, capacity)? { self.flush_page(ranges)?; }
        }
        Ok(())
    }

    fn try_fill_page(&mut self, part: &mut &[u8], capacity: num::NonZero<usize>) -> Result<bool, Error> {
        let page = match &mut self.staging {
            Some(page) => page,
            slot @ None => slot.insert(storage::Owned::try_with(capacity.get()).map_err(Error::Storage)?),
        };
        page.spare().drain(part);
        Ok(page.len() == capacity.get())
    }

    /// # Safety
    /// Ranges is the unchanged companion issued by this ingress's root.
    pub unsafe fn finish<'a>(&'a mut self, ranges: &mut Ranges) -> Result<Finished<'a, 'd, C>, Error> {
        self.flush_page(ranges)?;
        Ok(Finished { source: self })
    }

    fn flush_page(&mut self, ranges: &mut Ranges) -> Result<(), Error> {
        let Some(page) = self.staging.take() else { return Ok(()); };
        let added = C::page_parts(&self.page_parts, ranges);
        let next = C::add_parts(self.parts, added).map_err(Error::Assembly)?;
        let source = C::flush_page(&mut self.page_parts, ranges, page.freeze())?;
        match self.retained.try_append(source) {
            Ok(()) => { self.parts = next; Ok(()) }
            Err(rejected) => {
                let (source, error) = rejected.into_parts();
                drop(source);
                Err(Error::Assembly(error))
            }
        }
    }

    pub fn append_to<B: admit::Extent, E: credit::Evidence>(
        &mut self, receiver: &mut Receiving<'d, C, admit::Open, C::Parts, B>, event: &mut E,
    ) -> Result<(), PushError<segments::Source<'d>, assembly::Error>> {
        let source = mem::replace(&mut self.retained, segments::Source::EMPTY);
        let parts = mem::take(&mut self.parts);
        receiver.append_parts(source, parts, event)
    }

    pub fn push_to<D: Codec<'d, Buffer = C, Parts = C::Parts>, B: admit::Extent, O: credit::Origin, E: credit::Evidence>(
        &mut self, receiver: &mut credit::Loan<&mut Receiving<'d, D, admit::Open, D::Credit, B>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>, event: &mut E,
        rmax: credit::Limits, cmax: credit::Limits,
    ) -> Result<(), PushError<segments::Source<'d>, D::PushError>> {
        let source = mem::replace(&mut self.retained, segments::Source::EMPTY);
        let parts = mem::take(&mut self.parts);
        Receiving::push_parts(receiver, ledger, event, source, parts, rmax, cmax)
    }

    fn staging_len(&self) -> usize { self.staging.as_ref().map_or(0, |page| page.len()) }
}

const _: () = {
    assert!(mem::size_of::<Shape>() == mem::size_of::<bool>());
    assert!(mem::align_of::<Shape>() == mem::align_of::<bool>());
    assert!(PAGE_BYTES <= u16::MAX as usize);
    assert!(MAX_CHUNK_PAYLOAD_RANGES < u16::MAX as usize);
    assert!(mem::size_of::<Ranges>() == mem::size_of::<(Vec<(u16, u16)>, Option<u16>)>());
};
