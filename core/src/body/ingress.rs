use core::{mem, num};
use std::collections;

use o3::{
    alloc,
    buffer::{hold::{self, ranges}, resident, segments, storage, write::SpareExt as _},
    mem::{Rejected, rc, slot},
};
use ranges::retain;
use retain::Error::{Metadata, Retain};
use sark_http::h1::chunk::Boundary;
use segments::assembly;
use storage::range;

use super::{Body, Buffer, Codec, PushError, admit, credit};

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
    ) -> Result<Option<segments::raw::Data<'d>>, Error> {
        let result = match self {
            Self::Inline { end, .. } => match *end {
                None => Ok(segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(page))),
                Some(end) => match page.project(0..usize::from(end)) {
                    Ok(part) => Ok(segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(part))),
                    Err(rejected) => Err(Error::Range(rejected.into_parts().1)),
                },
            },
            Self::Heap(ranges) => hold::raw::Set::try_new(&page, ranges, page.len())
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
pub enum Shape {
    Flat,
    Segmented,
}

pub trait Ingress<'d, C: Buffer<'d>>: Default + Sized {
    fn retained_len(&self) -> usize;
    fn audit_chunks(&self) -> usize;

    /// # Safety
    /// The parser completed and flushed this owner; len is its admitted logical body length.
    unsafe fn complete<'a>(
        source: slot::Occupied<'a, Self>,
        scan: C::Scan,
        len: usize,
    ) -> Result<C::Completed<'a, (), ()>, Rejected<slot::Occupied<'a, Self>, C::Error>>
    where
        C: 'a,
        'd: 'a;

    /// # Safety
    /// Ranges and this ingress belong to the same original root.
    unsafe fn start(&mut self, ranges: &mut Ranges, shape: Shape);

    /// # Safety
    /// Ranges retains the association established by start.
    unsafe fn push_flat(
        &mut self,
        ranges: &mut Ranges,
        part: &[u8],
        body_len: num::NonZero<usize>,
    ) -> Result<(), Error>;

    /// # Safety
    /// Ranges retains the association established by start.
    unsafe fn push_segment(
        &mut self,
        ranges: &mut Ranges,
        part: &[u8],
        boundary: Boundary,
    ) -> Result<(), Error>;

    /// # Safety
    /// Ranges retains the association established by start.
    unsafe fn flush(&mut self, ranges: &mut Ranges) -> Result<(), Error>;

    /// # Safety
    /// The issuing parser completed and flushed this exact owner before publication.
    unsafe fn into_body<'a, B: admit::Extent>(
        source: slot::Occupied<'a, Self>,
        track: admit::Track<admit::Finished, B>,
        scan: C::Scan,
    ) -> Result<
        super::Body<'d, C, (), (), admit::Buffered, C::Parts>,
        Rejected<slot::Occupied<'a, Self>, super::Error>,
    >;

    fn append_to<B: admit::Extent, E: credit::Evidence>(
        &mut self,
        receiver: &mut Body<'d, C, (), (), admit::Open, C::Parts, B>,
        event: &mut E,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, assembly::Error>>
    where
        C: Buffer<'d>;

    fn push_to<D: Codec<'d, Buffer = C>, B: admit::Extent, O: credit::Origin, E: credit::Evidence>(
        &mut self,
        receiver: &mut credit::raw::Loan<&mut Body<'d, D, (), (), admit::Open, C::Credit, B>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, D::PushError>>;
}

impl<'d, C> Ingress<'d, C> for ()
where
    C: Buffer<'d, Storage<(), ()> = (), Credit = (), Parts = ()>,
{
    fn retained_len(&self) -> usize {
        0
    }
    fn audit_chunks(&self) -> usize {
        0
    }
    unsafe fn complete<'a>(
        mut source: slot::Occupied<'a, Self>,
        scan: C::Scan,
        len: usize,
    ) -> Result<C::Completed<'a, (), ()>, Rejected<slot::Occupied<'a, Self>, C::Error>>
    where
        C: 'a,
        'd: 'a,
    {
        let value = core::ptr::from_mut(source.get_mut());
        // SAFETY: the complete unit owner contains exactly this unit storage.
        unsafe { C::complete::<(), (), _>(source, value, scan, &(), len) }
    }
    unsafe fn start(&mut self, _: &mut Ranges, _: Shape) {}
    unsafe fn push_flat(
        &mut self,
        _: &mut Ranges,
        _: &[u8],
        _: num::NonZero<usize>,
    ) -> Result<(), Error> {
        Ok(())
    }
    unsafe fn push_segment(&mut self, _: &mut Ranges, _: &[u8], _: Boundary) -> Result<(), Error> {
        Ok(())
    }
    unsafe fn flush(&mut self, _: &mut Ranges) -> Result<(), Error> {
        Ok(())
    }

    unsafe fn into_body<'a, B: admit::Extent>(
        source: slot::Occupied<'a, Self>,
        track: admit::Track<admit::Finished, B>,
        scan: C::Scan,
    ) -> Result<
        super::Body<'d, C, (), (), admit::Buffered, C::Parts>,
        Rejected<slot::Occupied<'a, Self>, super::Error>,
    > {
        if let Err(error) = track.try_storage(0) {
            return Err(Rejected::new(source, error));
        }
        drop(source);
        Ok(super::Body {
            source: (),
            length: track.len(),
            scan,
            account: (),
            marker: core::marker::PhantomData,
        })
    }

    fn append_to<B: admit::Extent, E: credit::Evidence>(
        &mut self,
        _: &mut Body<'d, C, (), (), admit::Open, (), B>,
        event: &mut E,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, assembly::Error>>
    where
        C: Buffer<'d>,
    {
        event.reserved(E::credit(0, segments::Count::EMPTY));
        Ok(())
    }

    fn push_to<
        D: Codec<'d, Buffer = C>,
        B: admit::Extent,
        O: credit::Origin,
        E: credit::Evidence,
    >(
        &mut self,
        _: &mut credit::raw::Loan<&mut Body<'d, D, (), (), admit::Open, C::Credit, B>, O>,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut E,
        _: credit::Limits,
        _: credit::Limits,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, D::PushError>> {
        Ok(())
    }
}

pub struct Pages<'d, C: Buffer<'d>> {
    pub(in crate::body) retained: Option<segments::raw::Data<'d>>,
    pub(in crate::body) parts: C::Parts,
    pub(in crate::body) staging: Option<storage::Owned>,
    pub(in crate::body) page_parts: C::PageParts,
    segment_start: Option<u16>,
    shape: Shape,
}

impl<'d, C: Buffer<'d>> Default for Pages<'d, C> {
    fn default() -> Self {
        Self {
            retained: None,
            parts: C::Parts::default(),
            staging: None,
            page_parts: C::PageParts::default(),
            segment_start: None,
            shape: Shape::Flat,
        }
    }
}

impl<'d, C> Ingress<'d, C> for Pages<'d, C>
where
    C: Buffer<'d, Storage<(), ()> = Option<segments::raw::Data<'d>>>,
{
    unsafe fn complete<'a>(
        source: slot::Occupied<'a, Self>,
        scan: C::Scan,
        len: usize,
    ) -> Result<C::Completed<'a, (), ()>, Rejected<slot::Occupied<'a, Self>, C::Error>>
    where
        C: 'a,
        'd: 'a,
    {
        super::flow::raw::complete_pages(source, scan, len)
    }

    unsafe fn into_body<'a, B: admit::Extent>(
        mut source: slot::Occupied<'a, Self>,
        track: admit::Track<admit::Finished, B>,
        scan: C::Scan,
    ) -> Result<
        super::Body<'d, C, (), (), admit::Buffered, C::Parts>,
        Rejected<slot::Occupied<'a, Self>, super::Error>,
    > {
        if let Err(error) = track.try_storage(
            source
                .retained
                .as_ref()
                .map_or(0, |source| source.len().get()),
        ) {
            return Err(Rejected::new(source, error));
        }
        let ingress = source.get_mut();
        let source = ingress.retained.take();
        let parts = mem::take(&mut ingress.parts);
        Ok(super::Body {
            source,
            length: track.len(),
            scan,
            account: parts,
            marker: core::marker::PhantomData,
        })
    }

    fn retained_len(&self) -> usize {
        self.retained
            .as_ref()
            .map_or(0, |source| source.len().get())
            + self.staging_len()
    }

    fn audit_chunks(&self) -> usize {
        const { assert!(usize::BITS >= u32::BITS) };
        let retained = self.retained.as_ref().map_or(0, |source| {
            C::measure(source, &self.parts).chunks().into_raw() as usize
        });
        retained + usize::from(self.staging.is_some())
    }

    /// # Safety
    /// Ranges and ingress belong to the same issuing root throughout the body.
    unsafe fn start(&mut self, ranges: &mut Ranges, shape: Shape) {
        self.retained = None;
        self.parts = C::Parts::default();
        self.staging = None;
        C::clear_ranges(&mut self.page_parts, ranges);
        self.segment_start = None;
        self.shape = shape;
    }

    /// # Safety
    /// Ranges is the unchanged companion issued by this ingress's root.
    unsafe fn push_flat(
        &mut self,
        ranges: &mut Ranges,
        part: &[u8],
        body_len: num::NonZero<usize>,
    ) -> Result<(), Error> {
        self.push_bytes(ranges, part, body_len.min(PAGE))
    }

    /// # Safety
    /// Ranges is the unchanged companion issued by this ingress's root.
    unsafe fn push_segment(
        &mut self,
        ranges: &mut Ranges,
        mut part: &[u8],
        boundary: Boundary,
    ) -> Result<(), Error> {
        if part.is_empty() {
            return Ok(());
        }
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
                // SAFETY: push_segment receives the issuing root's original ranges.
                unsafe {
                    self.flush(ranges)?;
                }
                start = 0;
            }
        }
        match boundary {
            Boundary::End => {
                if let Some(page) = &self.staging {
                    C::push_range(&mut self.page_parts, ranges, start, page.len() as u16)?;
                }
            }
            Boundary::More => self.segment_start = Some(start),
        }
        Ok(())
    }

    /// # Safety
    /// Ranges is the unchanged companion issued by this ingress's root.
    unsafe fn flush(&mut self, ranges: &mut Ranges) -> Result<(), Error> {
        let Some(page) = self.staging.take() else {
            return Ok(());
        };
        let added = C::page_parts(&self.page_parts, ranges);
        let next = C::add_parts(self.parts, added).map_err(Error::Assembly)?;
        let source = C::flush_page(&mut self.page_parts, ranges, page.freeze())?;
        if let Some(source) = source {
            if let Err(rejected) = segments::raw::Data::try_extend(&mut self.retained, source) {
                let (source, error) = rejected.into_parts();
                drop(source);
                return Err(Error::Assembly(error));
            }
        }
        self.parts = next;
        Ok(())
    }

    fn append_to<B: admit::Extent, E: credit::Evidence>(
        &mut self,
        receiver: &mut Body<'d, C, (), (), admit::Open, C::Parts, B>,
        event: &mut E,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, assembly::Error>>
    where
        C: Buffer<'d>,
    {
        let source = self.retained.take();
        let parts = mem::take(&mut self.parts);
        receiver.append_parts(source, parts, event)
    }

    fn push_to<
        D: Codec<'d, Buffer = C>,
        B: admit::Extent,
        O: credit::Origin,
        E: credit::Evidence,
    >(
        &mut self,
        receiver: &mut credit::raw::Loan<&mut Body<'d, D, (), (), admit::Open, C::Credit, B>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, D::PushError>> {
        let source = self.retained.take();
        let parts = mem::take(&mut self.parts);
        Body::push_parts(receiver, ledger, event, source, parts, rmax, cmax)
    }
}

impl<'d, C> Pages<'d, C>
where
    C: Buffer<'d, Storage<(), ()> = Option<segments::raw::Data<'d>>>,
{
    fn push_bytes(
        &mut self,
        ranges: &mut Ranges,
        mut part: &[u8],
        capacity: num::NonZero<usize>,
    ) -> Result<(), Error> {
        while !part.is_empty() {
            if self.try_fill_page(&mut part, capacity)? {
                // SAFETY: callers pass the original ranges from push_flat or push_segment.
                unsafe {
                    self.flush(ranges)?;
                }
            }
        }
        Ok(())
    }

    fn try_fill_page(
        &mut self,
        part: &mut &[u8],
        capacity: num::NonZero<usize>,
    ) -> Result<bool, Error> {
        let page = match &mut self.staging {
            Some(page) => page,
            slot @ None => {
                slot.insert(storage::Owned::try_with(capacity.get()).map_err(Error::Storage)?)
            }
        };
        page.spare().drain(part);
        Ok(page.len() == capacity.get())
    }

    fn staging_len(&self) -> usize {
        self.staging.as_ref().map_or(0, |page| page.len())
    }
}

const _: () = {
    assert!(mem::size_of::<Shape>() == mem::size_of::<bool>());
    assert!(mem::align_of::<Shape>() == mem::align_of::<bool>());
    assert!(PAGE_BYTES <= u16::MAX as usize);
    assert!(MAX_CHUNK_PAYLOAD_RANGES < u16::MAX as usize);
    assert!(mem::size_of::<Ranges>() == mem::size_of::<(Vec<(u16, u16)>, Option<u16>)>());
};
