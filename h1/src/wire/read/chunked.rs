use crate::http::chunk;
use crate::wire::{
    body::{Complete, Decode, Payload},
    read::Flow,
};
use core::mem;
use o3::{buffer::hold, mem::slot};
use sark_core::body::ingress::Boundary;
use sark_core::body::{
    Intake,
    flow::{Buffer, Codec, Flushed, Ingress},
    ingress::{Ranges, Shape},
};

type Decoded<'pages, 'd, C, G> = Result<
    (
        Option<(usize, Flow)>,
        slot::Occupied<'pages, <<C as Codec<'d>>::Buffer as Buffer<'d>>::Ingress, G>,
    ),
    Decode,
>;

pub(crate) struct Borrowed<'frame> {
    source: &'frame mut Chunked,
}

impl<'frame> Borrowed<'frame> {
    pub(crate) fn len(&self) -> usize {
        self.source.ranges.bytes()
    }

    pub(crate) fn into_ranges(self) -> &'frame hold::raw::Ordered {
        &self.source.ranges
    }

    pub(crate) fn take_ranges(self) -> hold::raw::Ordered {
        mem::take(&mut self.source.ranges)
    }
}

pub struct Chunked {
    decoder: chunk::Framer,
    ranges: hold::raw::Ordered,
    boundary: Boundary,
}

impl Default for Chunked {
    fn default() -> Self {
        Self {
            decoder: chunk::Framer::new(),
            ranges: hold::raw::Ordered::default(),
            boundary: Boundary::End,
        }
    }
}

impl Chunked {
    pub(crate) fn recycle(&mut self, ranges: hold::raw::Ordered) {
        self.ranges = ranges;
    }

    pub fn decode<'pages, 'd, C: Codec<'d>, G>(
        &mut self,
        input: crate::View<'_>,
        head: usize,
        limits: &chunk::Limit,
        scan: &mut <C::Buffer as Buffer<'d>>::Scan,
        pages: slot::Vacant<'pages, <C::Buffer as Buffer<'d>>::Ingress, G>,
        ranges: &mut Ranges,
    ) -> Decoded<'pages, 'd, C, G> {
        let bytes = input.as_slice();
        let Some(suffix) = bytes.get(head..) else {
            return Err(Decode::Framing);
        };
        self.decoder.reset();
        self.boundary = Boundary::End;
        self.ranges.clear();
        if <C::Buffer as Buffer<'d>>::INTAKE == Intake::Retain {
            self.ranges
                .try_reserve(limits.body_bytes().min(crate::MAX_CHUNK_PAYLOAD_RANGES))
                .map_err(Decode::Reserve)?;
        }
        let mut pages = Ingress::<'d, C::Buffer>::start(pages, Shape::Segmented);
        let result = self.drive::<C, true>(bytes, suffix, limits, scan, pages.get_mut(), ranges)?;
        Ok((result, pages))
    }

    fn drive<'d, C: Codec<'d>, const FIRST: bool>(
        &mut self,
        bytes: &[u8],
        mut suffix: &[u8],
        limits: &chunk::Limit,
        scan: &mut <C::Buffer as Buffer<'d>>::Scan,
        pages: &mut <C::Buffer as Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<Option<(usize, Flow)>, Decode> {
        let mut flow = if FIRST {
            Flow::Borrowed
        } else {
            Flow::Streamed
        };
        if <C::Buffer as Buffer<'d>>::INTAKE == Intake::Discard {
            let scanned = self.decoder.scan(suffix, limits).map_err(Decode::Wire)?;
            if self.decoder.trailers().is_none() {
                return Ok(None);
            }
            let end = bytes.len() - suffix.len() + scanned.len();
            return Ok(Some((end, flow)));
        }
        let consumed = loop {
            match self
                .decoder
                .decode(suffix, limits, usize::MAX)
                .map_err(Decode::Wire)?
            {
                chunk::Fragment::More(_) | chunk::Fragment::Trailer(_) => {
                    if let Flow::Borrowed = flow
                        && <C::Buffer as Buffer<'d>>::INTAKE == Intake::Retain
                    {
                        self.promote::<C>(bytes, pages, ranges)?;
                    }
                    return Ok(None);
                }
                chunk::Fragment::Data {
                    rest,
                    bytes: part,
                    boundary,
                } => {
                    suffix = rest;
                    if <C::Buffer as Buffer<'d>>::INTAKE == Intake::Scan {
                        <C::Buffer as Buffer<'d>>::scan(scan, part.as_ref());
                        continue;
                    }
                    if let Flow::Borrowed = flow {
                        if self.ranges.count() < crate::MAX_CHUNK_PAYLOAD_RANGES {
                            let end = bytes.len() - suffix.len();
                            let start = end - part.len().get();
                            self.ranges.try_push(start..end)?;
                            self.boundary = boundary;
                            continue;
                        }
                        self.promote::<C>(bytes, pages, ranges)?;
                        flow = Flow::Streamed;
                    }
                    Ingress::<'d, C::Buffer>::push_segment(pages, ranges, part, boundary)?;
                }
                chunk::Fragment::Complete { consumed, .. } => {
                    break bytes.len() - suffix.len() + consumed.get();
                }
            }
        };
        Ok(Some((consumed, flow)))
    }

    pub fn resume<'d, C: Codec<'d>>(
        &mut self,
        wire: &[u8],
        limits: &chunk::Limit,
        scan: &mut <C::Buffer as Buffer<'d>>::Scan,
        pages: &mut <C::Buffer as Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<Option<Complete>, Decode> {
        let frame = self.drive::<C, false>(wire, wire, limits, scan, pages, ranges)?;
        match frame {
            Some((consumed, _)) => Ok(Some(Complete {
                consumed,
                body_len: self.decoder.body_bytes(),
            })),
            None => Ok(None),
        }
    }

    pub(crate) fn payload<'ranges, 'pages, 'd, C: Codec<'d>, I>(
        &'ranges mut self,
        flow: Flow,
        pages: slot::Occupied<'pages, <C::Buffer as Buffer<'d>>::Ingress>,
        ranges: &mut Ranges,
    ) -> Result<Payload<'ranges, 'pages, 'd, C, I>, Decode> {
        Ok(match (<C::Buffer as Buffer<'d>>::INTAKE, flow) {
            (Intake::Retain, Flow::Borrowed) => {
                drop(pages);
                Payload::Chunked(Borrowed { source: self })
            }
            (Intake::Retain, Flow::Streamed) => Payload::Streamed(
                Flushed::try_new::<C::Buffer>(pages, ranges)?,
                self.decoder.body_bytes(),
            ),
            (Intake::Discard | Intake::Scan, _) => {
                drop(pages);
                Payload::Discarded(self.decoder.body_bytes())
            }
        })
    }

    fn promote<'d, C: Codec<'d>>(
        &mut self,
        bytes: &[u8],
        pages: &mut <C::Buffer as Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<(), Decode> {
        let set = self.ranges.try_set(bytes)?;
        let parts = set.chunks();
        let count = parts.len();
        for (index, part) in parts.enumerate() {
            let boundary = if index + 1 == count {
                self.boundary
            } else {
                Boundary::End
            };
            Ingress::<'d, C::Buffer>::push_segment(pages, ranges, part, boundary)?;
        }
        self.ranges.clear();
        Ok(())
    }
}

const _: () = {
    assert!(mem::size_of::<Flow>() == 1);
    assert!(mem::size_of::<Borrowed<'static>>() == mem::size_of::<usize>());
};
