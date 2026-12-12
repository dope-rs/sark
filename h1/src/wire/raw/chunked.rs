use crate::wire::{
    self,
    body::{Complete, Decode, Payload},
};
use core::mem;
use o3::{buffer, mem::slot};
use sark_core::body::{
    Intake, flow,
    ingress::{Ranges, Shape},
};
use sark_http::h1::chunk::{self, Boundary};

type Decoded<'pages, 'd, C> = Result<
    (
        Option<(usize, wire::raw::Flow)>,
        slot::Occupied<
            'pages,
            <<C as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Ingress,
        >,
    ),
    Decode,
>;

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

pub struct Chunked {
    decoder: chunk::Framer,
    ranges: Vec<(u32, u32)>,
    boundary: Boundary,
}

impl Default for Chunked {
    fn default() -> Self {
        Self {
            decoder: chunk::Framer::new(),
            ranges: Vec::new(),
            boundary: Boundary::End,
        }
    }
}

impl Chunked {
    /// # Safety
    /// Pages is vacant in the issuing request root; ranges is its unchanged companion.
    pub unsafe fn decode<'pages, 'd, C: flow::raw::Codec<'d>>(
        &mut self,
        input: crate::View<'_>,
        head: usize,
        limits: &chunk::Limit,
        scan: &mut <C::Buffer as flow::raw::Buffer<'d>>::Scan,
        pages: &'pages mut mem::MaybeUninit<<C::Buffer as flow::raw::Buffer<'d>>::Ingress>,
        ranges: &mut Ranges,
    ) -> Decoded<'pages, 'd, C> {
        let bytes = input.as_slice();
        let Some(suffix) = bytes.get(head..) else {
            return Err(Decode::Framing);
        };
        self.decoder.reset();
        self.boundary = Boundary::End;
        self.ranges.clear();
        if <C::Buffer as flow::raw::Buffer<'d>>::INTAKE == Intake::Retain {
            self.ranges
                .try_reserve_exact(limits.body_bytes().min(crate::MAX_CHUNK_PAYLOAD_RANGES))
                .map_err(Decode::Reserve)?;
        }
        let mut pages = flow::raw::Ingress::<'d, C::Buffer>::start(
            slot::Vacant::new(pages),
            ranges,
            Shape::Segmented,
        );
        // SAFETY: drive receives this initialized owner and its unchanged ranges.
        let result =
            unsafe { self.drive::<C, true>(bytes, suffix, limits, scan, pages.get_mut(), ranges) }?;
        Ok((result, pages))
    }

    unsafe fn drive<'d, C: flow::raw::Codec<'d>, const FIRST: bool>(
        &mut self,
        bytes: &[u8],
        mut suffix: &[u8],
        limits: &chunk::Limit,
        scan: &mut <C::Buffer as flow::raw::Buffer<'d>>::Scan,
        pages: &mut <C::Buffer as flow::raw::Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<Option<(usize, wire::raw::Flow)>, Decode> {
        let mut flow = if FIRST {
            wire::raw::Flow::Borrowed
        } else {
            wire::raw::Flow::Streamed
        };
        if <C::Buffer as flow::raw::Buffer<'d>>::INTAKE == Intake::Discard {
            let scanned = self.decoder.scan(suffix, limits).map_err(Decode::Wire)?;
            if !scanned.is_complete() {
                return Ok(None);
            }
            let end = bytes.len() - suffix.len() + scanned.into_slice().len();
            return Ok(Some((end, flow)));
        }
        let consumed = loop {
            match self
                .decoder
                .decode(suffix, limits, usize::MAX)
                .map_err(Decode::Wire)?
            {
                chunk::Fragment::More(_) | chunk::Fragment::Trailer(_) => {
                    if let wire::raw::Flow::Borrowed = flow
                        && <C::Buffer as flow::raw::Buffer<'d>>::INTAKE == Intake::Retain
                    {
                        // SAFETY: promote borrows the original input owning this drive's ranges.
                        unsafe {
                            self.promote::<C>(bytes, pages, ranges)?;
                        }
                    }
                    return Ok(None);
                }
                chunk::Fragment::Data {
                    consumed,
                    bytes: part,
                    boundary,
                } => {
                    // SAFETY: the framer admitted this prefix in this same suffix.
                    suffix = unsafe { suffix.get_unchecked(consumed.get()..) };
                    if <C::Buffer as flow::raw::Buffer<'d>>::INTAKE == Intake::Scan {
                        <C::Buffer as flow::raw::Buffer<'d>>::scan(scan, part);
                        continue;
                    }
                    if let wire::raw::Flow::Borrowed = flow {
                        if self.ranges.len() < crate::MAX_CHUNK_PAYLOAD_RANGES {
                            let end = bytes.len() - suffix.len();
                            self.push_range(end - part.len(), end, boundary)?;
                            continue;
                        }
                        // SAFETY: these ranges describe bytes in this drive's input.
                        unsafe { self.promote::<C>(bytes, pages, ranges)? };
                        flow = wire::raw::Flow::Streamed;
                    }
                    // SAFETY: the framer admitted a nonempty part; the storage pair belongs to this request.
                    unsafe {
                        flow::raw::Ingress::<'d, C::Buffer>::push_segment(
                            pages,
                            ranges,
                            buffer::raw::Source::nonempty(part),
                            boundary,
                        )?
                    };
                }
                chunk::Fragment::Complete { consumed, .. } => {
                    break bytes.len() - suffix.len() + consumed.get();
                }
            }
        };
        Ok(Some((consumed, flow)))
    }

    /// # Safety
    /// Pages and ranges retain the association established by decode.
    pub unsafe fn resume<'d, C: flow::raw::Codec<'d>>(
        &mut self,
        wire: &[u8],
        limits: &chunk::Limit,
        scan: &mut <C::Buffer as flow::raw::Buffer<'d>>::Scan,
        pages: &mut <C::Buffer as flow::raw::Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<Option<Complete>, Decode> {
        // SAFETY: the caller preserves the same pending root between turns.
        let frame = unsafe { self.drive::<C, false>(wire, wire, limits, scan, pages, ranges)? };
        match frame {
            Some((consumed, _)) => Ok(Some(Complete {
                consumed,
                body_len: self.decoder.body_bytes(),
            })),
            None => Ok(None),
        }
    }

    /// # Safety
    /// Decode completed with this flow and the unchanged pages/ranges pair.
    pub(crate) unsafe fn payload<'ranges, 'pages, 'd, C: flow::raw::Codec<'d>>(
        &'ranges self,
        flow: wire::raw::Flow,
        mut pages: slot::Occupied<'pages, <C::Buffer as flow::raw::Buffer<'d>>::Ingress>,
        ranges: &mut Ranges,
    ) -> Result<Payload<'ranges, 'pages, 'd, C>, Decode> {
        Ok(match (<C::Buffer as flow::raw::Buffer<'d>>::INTAKE, flow) {
            (Intake::Retain, wire::raw::Flow::Borrowed) => {
                drop(pages);
                Payload::Chunked(Borrowed { source: self })
            }
            (Intake::Retain, wire::raw::Flow::Streamed) => {
                unsafe {
                    flow::raw::Ingress::<'d, C::Buffer>::flush(pages.get_mut(), ranges)?;
                }
                Payload::Streamed(pages, self.decoder.body_bytes())
            }
            (Intake::Discard | Intake::Scan, _) => {
                drop(pages);
                Payload::Discarded(self.decoder.body_bytes())
            }
        })
    }

    unsafe fn promote<'d, C: flow::raw::Codec<'d>>(
        &mut self,
        bytes: &[u8],
        pages: &mut <C::Buffer as flow::raw::Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<(), Decode> {
        let count = self.ranges.len();
        for (index, &(start, end)) in self.ranges.iter().enumerate() {
            // SAFETY: Framer produced these ranges from this same input;
            // only the first drive promotes before returning.
            let part = unsafe { bytes.get_unchecked(start as usize..end as usize) };
            let boundary = if index + 1 == count {
                self.boundary
            } else {
                Boundary::End
            };
            // SAFETY: the recorded part is nonempty and this is the issuing root's original pair.
            unsafe {
                flow::raw::Ingress::<'d, C::Buffer>::push_segment(
                    pages,
                    ranges,
                    buffer::raw::Source::nonempty(part),
                    boundary,
                )?;
            }
        }
        self.ranges.clear();
        Ok(())
    }

    fn push_range(&mut self, start: usize, end: usize, boundary: Boundary) -> Result<(), Decode> {
        let maximum = u32::MAX as usize;
        if end > maximum {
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
    assert!(mem::size_of::<wire::raw::Flow>() == 1);
    assert!(mem::size_of::<Borrowed<'static>>() == mem::size_of::<usize>());
};
