use std::{collections, mem};

use sark_core::body::{Buffer, Codec, Intake};
use sark_http::h1::chunk::{self, Boundary};

use crate::wire::body::{Payload, fixed};
use sark_core::body::ingress::{self, Ranges, Shape};

pub(crate) struct Borrowed<'frame> {
    source: &'frame Chunked,
}

impl<'frame> Borrowed<'frame> {
    pub(crate) fn len(&self) -> usize {
        self.source.decoder.body_bytes()
    }

    pub(crate) fn into_ranges(self) -> &'frame [(u32, u32)] {
        &self.source.ranges
    }
}

#[derive(Debug)]
pub enum Decode {
    Wire(chunk::Error),
    Range {
        start: usize,
        end: usize,
        maximum: usize,
    },
    Framing,
    Ingress(ingress::Error),
    Reserve(collections::TryReserveError),
}

impl From<ingress::Error> for Decode {
    fn from(error: ingress::Error) -> Self {
        Self::Ingress(error)
    }
}

pub struct Chunked {
    decoder: chunk::Framer,
    ranges: Vec<(u32, u32)>,
    boundary: Boundary,
}

#[derive(Clone, Copy)]
pub enum Flow {
    Borrowed,
    Streamed,
}

impl Default for Chunked {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl Chunked {
    pub(crate) fn new(ranges: Vec<(u32, u32)>) -> Self {
        Self {
            decoder: chunk::Framer::new(),
            ranges,
            boundary: Boundary::End,
        }
    }

    /// # Safety
    /// Pages and ranges are disjoint fields of the same issuing request root.
    pub unsafe fn decode<'d, C: Codec<'d>>(
        &mut self,
        input: crate::View<'_>,
        head: usize,
        max: usize,
        limits: &chunk::Limit,
        scan: &mut <C::Buffer as sark_core::body::Buffer<'d>>::Scan,
        pages: &mut <C::Buffer as Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<Option<(usize, Flow)>, Decode> {
        let Some(suffix) = input.as_slice().get(head..) else {
            return Err(Decode::Framing);
        };
        self.decoder = chunk::Framer::new();
        self.boundary = Boundary::End;
        self.ranges.clear();
        if <C::Buffer as sark_core::body::Buffer<'d>>::INTAKE
            == Intake::Retain
        {
            let cap = max.min(crate::MAX_CHUNK_PAYLOAD_RANGES);
            if self.ranges.capacity() < cap {
                self.ranges
                    .try_reserve_exact(cap)
                    .map_err(Decode::Reserve)?;
            }
            // SAFETY: decode has the original exclusive request-root pair.
            unsafe {
                ingress::Ingress::<'d, C::Buffer>::start(pages, ranges, Shape::Segmented);
            }
        }
        // SAFETY: drive receives the same pair without changing either owner.
        unsafe { self.drive::<C, true>(input, suffix, limits, scan, pages, ranges) }
    }

    unsafe fn drive<'d, C: Codec<'d>, const FIRST: bool>(
        &mut self,
        input: crate::View<'_>,
        mut suffix: &[u8],
        limits: &chunk::Limit,
        scan: &mut <C::Buffer as sark_core::body::Buffer<'d>>::Scan,
        pages: &mut <C::Buffer as Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<Option<(usize, Flow)>, Decode> {
        let req = input.as_slice();
        let mut flow = if FIRST {
            Flow::Borrowed
        } else {
            Flow::Streamed
        };
        if <C::Buffer as sark_core::body::Buffer<'d>>::INTAKE
            == Intake::Discard
        {
            let scanned = match self.decoder.scan(suffix, limits) {
                Ok(scanned) => scanned,
                Err(error) => return Err(Decode::Wire(error)),
            };
            if !scanned.is_complete() {
                return Ok(None);
            }
            let end = req.len() - suffix.len() + scanned.into_slice().len();
            return Ok(Some((end, flow)));
        }
        let consumed = loop {
            let event = match self.decoder.decode(suffix, limits, usize::MAX) {
                Ok(event) => event,
                Err(error) => return Err(Decode::Wire(error)),
            };
            let used = match &event {
                chunk::Fragment::More(consumed) => *consumed,
                chunk::Fragment::Trailer(consumed)
                | chunk::Fragment::Data { consumed, .. }
                | chunk::Fragment::Complete { consumed, .. } => consumed.get(),
            };
            let Some(rest) = suffix.get(used..) else {
                return Err(Decode::Framing);
            };
            suffix = rest;
            let end = req.len() - suffix.len();
            match event {
                chunk::Fragment::More(_) | chunk::Fragment::Trailer(_) => {
                    if let Flow::Borrowed = flow {
                        // SAFETY: promotion uses this drive's original pair.
                        unsafe {
                            self.promote::<C>(input, pages, ranges)?;
                        }
                    }
                    return Ok(None);
                }
                chunk::Fragment::Data {
                    bytes, boundary, ..
                } => {
                    if bytes.is_empty() {
                        continue;
                    }
                    if <C::Buffer as sark_core::body::Buffer<'d>>::INTAKE == Intake::Scan {
                        <C::Buffer as Buffer<'d>>::scan(scan, bytes);
                    } else if let Flow::Streamed = flow {
                        // SAFETY: both storage fields belong to the current request.
                        unsafe {
                            ingress::Ingress::<'d, C::Buffer>::push_segment(
                                pages, ranges, bytes, boundary,
                            )?;
                        }
                    } else if self.ranges.len() == crate::MAX_CHUNK_PAYLOAD_RANGES {
                        // SAFETY: promotion uses this drive's original pair.
                        unsafe {
                            self.promote::<C>(input, pages, ranges)?;
                        }
                        flow = Flow::Streamed;
                        // SAFETY: both storage fields belong to the current request.
                        unsafe {
                            ingress::Ingress::<'d, C::Buffer>::push_segment(
                                pages, ranges, bytes, boundary,
                            )?;
                        }
                    } else {
                        self.push_range(end - bytes.len(), end, boundary)?;
                    }
                }
                chunk::Fragment::Complete { .. } => break end,
            }
        };
        Ok(Some((consumed, flow)))
    }

    /// # Safety
    /// Pages and ranges retain the association established by decode.
    pub unsafe fn resume<'d, C: Codec<'d>>(
        &mut self,
        wire: &[u8],
        limits: &chunk::Limit,
        scan: &mut <C::Buffer as sark_core::body::Buffer<'d>>::Scan,
        pages: &mut <C::Buffer as Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<Option<fixed::Complete>, Decode> {
        // SAFETY: the caller preserves the same pending root between turns.
        let frame = unsafe {
            self.drive::<C, false>(
                crate::View::Borrowed(wire),
                wire,
                limits,
                scan,
                pages,
                ranges,
            )?
        };
        match frame {
            Some((consumed, _)) => Ok(Some(fixed::Complete {
                consumed,
                body_len: self.decoder.body_bytes(),
            })),
            None => Ok(None),
        }
    }

    /// # Safety
    /// Decode completed with this flow and the unchanged pages/ranges pair.
    pub(crate) unsafe fn payload<'ranges, 'pages, 'd, C: Codec<'d>>(
        &'ranges self,
        flow: Flow,
        mut pages: o3::mem::slot::Occupied<'pages, <C::Buffer as Buffer<'d>>::Ingress>,
        ranges: &mut Ranges,
    ) -> Result<Payload<'ranges, 'pages, 'd, C>, Decode> {
        Ok(
            match (
                <C::Buffer as sark_core::body::Buffer<'d>>::INTAKE,
                flow,
            ) {
                (Intake::Retain, Flow::Borrowed) => {
                    drop(pages);
                    Payload::Chunked(Borrowed { source: self })
                }
                (Intake::Retain, Flow::Streamed) => {
                    unsafe {
                        ingress::Ingress::<'d, C::Buffer>::flush(pages.get_mut(), ranges)?;
                    }
                    Payload::Streamed(pages)
                }
                (Intake::Discard | Intake::Scan, _) => {
                    drop(pages);
                    Payload::Discarded(self.decoder.body_bytes())
                }
            },
        )
    }

    unsafe fn promote<'d, C: Codec<'d>>(
        &mut self,
        input: crate::View<'_>,
        pages: &mut <C::Buffer as Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<(), Decode> {
        if <C::Buffer as sark_core::body::Buffer<'d>>::INTAKE
            == Intake::Retain
        {
            let req = input.as_slice();
            let count = self.ranges.len();
            for (index, &(start, end)) in self.ranges.iter().enumerate() {
                // These ranges came from Framer fragments of this same input.
                // Only the first drive calls promote before returning.
                let part = unsafe { req.get_unchecked(start as usize..end as usize) };
                let boundary = if index + 1 == count {
                    self.boundary
                } else {
                    Boundary::End
                };
                // SAFETY: this is the issuing root's original pair.
                unsafe {
                    ingress::Ingress::<'d, C::Buffer>::push_segment(pages, ranges, part, boundary)?;
                }
            }
            self.ranges.clear();
        }
        Ok(())
    }

    fn push_range(&mut self, start: usize, end: usize, boundary: Boundary) -> Result<(), Decode> {
        let maximum = u32::MAX as usize;
        if start > maximum || end > maximum {
            return Err(Decode::Range {
                start,
                end,
                maximum,
            });
        }
        let start = start as u32;
        let end = end as u32;
        if let Some(last) = self.ranges.last_mut()
            && last.1 == start
        {
            last.1 = end;
        } else {
            self.ranges.push((start, end));
        }
        self.boundary = boundary;
        Ok(())
    }
}

const _: () = {
    assert!(mem::size_of::<Flow>() == 1);
    assert!(mem::size_of::<Borrowed<'static>>() == mem::size_of::<usize>());
};
