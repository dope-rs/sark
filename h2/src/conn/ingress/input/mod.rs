use std::{mem::MaybeUninit, num::NonZero};

use crate::block::Initial;
use o3::{
    alloc,
    buffer::{
        self, hold, pool, resident,
        segments::{self, queue},
        storage,
        write::consume::Consume as _,
    },
    mem::{self, slot},
};
use sark_core::http::{field::metadata::section::Policy, preface};
use sark_core::life::session;

use crate::{
    conn,
    conn::{
        event,
        ingress::{self},
    },
    frame::{self, layout, numbers},
};

mod payloads;

pub(in crate::conn) fn frame_len(
    kind: u8,
    length: numbers::Length,
    max: numbers::Limit,
) -> Result<usize, conn::Error> {
    if length.into_u32() > max.into_u32() {
        return Err(conn::Error::FrameLimit {
            kind,
            actual: length.into_usize(),
            limit: max.into_usize(),
        });
    }
    Ok(frame::HEADER_LEN + length.into_usize())
}

#[derive(Clone, Copy)]
pub(in crate::conn) struct Plan {
    pub(in crate::conn) permits: pool::Width<1>,
    pub(in crate::conn) segments: segments::Plan,
}

pub(crate) enum Frame<'a, C: session::Storage> {
    Queued(queue::Drain<'a, C>),
    Borrowed {
        consumed: &'a mut usize,
        total: usize,
    },
}

pub(crate) struct Data<'a, 'd, P: Policy, C: session::Storage, E: event::Evidence, K: Initial> {
    pub(crate) frame: Frame<'a, C>,
    pub(crate) event: slot::Vacant<'a, event::Event<'d, K, P, E>, (), slot::Tagged>,
    pub(crate) payload: event::DataPayload<'d>,
}

pub(crate) struct FrameInput<
    'd,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>> = storage::Shared,
> {
    pub(crate) bytes: queue::Fifo<C>,
    pub(in crate::conn) retention: hold::Retention<C>,
    payloads: event::Payloads<'d>,
    preface: ingress::PrefacePhase,
}

pub(crate) struct Full<C>(mem::Rejected<C, queue::Error>);

impl<C> Full<C> {
    pub(crate) fn into_parts(self) -> (C, conn::Error) {
        let (bytes, error) = self.0.into_parts();
        (bytes, conn::Error::InputFull(error))
    }

    pub(crate) fn reject(self) -> conn::Error {
        conn::Error::InputFull(self.0.discard())
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(in crate::conn) enum Refill {
    Added,
    Exhausted,
}

const _: () = {
    assert!(core::mem::size_of::<Refill>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Refill>() == core::mem::align_of::<bool>());
};

pub(crate) enum Preface {
    Established,
    Progress,
    Missing,
    Settings(layout::Header),
}

impl<C: session::Storage> Frame<'_, C> {
    pub(crate) fn commit(self) {
        match self {
            Self::Queued(prefix) => prefix.commit(),
            Self::Borrowed { consumed, total } => *consumed = total,
        }
    }

    pub(crate) fn reject(self, error: conn::Error) -> Result<(), conn::Error> {
        self.commit();
        Err(error)
    }
}

/// The DATA transaction reads, retains, and commits through one exact input.
pub(crate) trait Source<'d, C: session::Storage> {
    fn copy<const N: usize>(&self, start: usize, target: &mut [u8; N]) -> Result<(), conn::Error>;

    fn retain_data(&self, start: usize, len: usize) -> Result<event::DataPayload<'d>, conn::Error>;

    fn prepare(&mut self, total: usize) -> Result<Frame<'_, C>, conn::Error>;

    fn unpadded(&self, header: layout::Header) -> Result<(usize, usize), conn::Error> {
        use numbers::Flags;
        let start = frame::HEADER_LEN;
        let len = header.length.into_usize();
        if !header.flags.contains(Flags::PADDED) {
            return Ok((start, len));
        }
        if len == 0 {
            return Err(conn::Error::ParseError(numbers::ParseError::Padding {
                actual: 0,
                required: 1,
            }));
        }
        let mut byte = [0; 1];
        self.copy(start, &mut byte)?;
        let required = byte[0] as usize + 1;
        if required > len {
            return Err(conn::Error::ParseError(numbers::ParseError::Padding {
                actual: len,
                required,
            }));
        }
        Ok((start + 1, len - required))
    }

    fn prepare_data<'a, P: Policy, E: event::Evidence, K: Initial>(
        &'a mut self,
        event: slot::Vacant<'a, event::Event<'d, K, P, E>, (), slot::Tagged>,
        start: usize,
        len: usize,
        total: usize,
    ) -> Result<Data<'a, 'd, P, C, E, K>, conn::Error> {
        let payload = self.retain_data(start, len)?;
        let frame = self.prepare(total)?;
        Ok(Data {
            frame,
            event,
            payload,
        })
    }
}

impl<'d, C: session::Storage + Into<storage::Shared<resident::State<'d>>>> FrameInput<'d, C> {
    pub(in crate::conn) fn root(
        &self,
    ) -> &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>> {
        &self.payloads.segments
    }

    pub(in crate::conn) fn fixed<'a, const N: usize>(
        &'a self,
        header: layout::Header,
        scratch: &'a mut MaybeUninit<[u8; N]>,
    ) -> Result<&'a [u8; N], conn::Error> {
        let length = header.length.into_usize();
        if length != N {
            return Err(conn::Error::ParseError(header.kind.size_error::<N>(length)));
        }
        let payload = queue::Array::try_new(&self.bytes.cursor(), frame::HEADER_LEN)
            .map_err(conn::Error::Input)?;
        Ok(payload.read(scratch))
    }

    pub(in crate::conn) fn consume(&mut self, total: usize) -> Result<(), conn::Error> {
        self.bytes.try_consume(total).map_err(conn::Error::Consume)
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.preface == ingress::PrefacePhase::Established
    }

    pub(super) fn try_new(
        capacity: queue::Capacity,
        plan: Plan,
        preface: ingress::PrefacePhase,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            bytes: queue::Fifo::try_with(capacity)?,
            retention: hold::Retention::default(),
            payloads: event::Payloads::try_new(plan)?,
            preface,
        })
    }

    pub(crate) fn push(&mut self, bytes: C) -> Result<(), Full<C>> {
        self.bytes.try_push(bytes).map_err(Full)
    }

    pub(in crate::conn) fn refill(
        &mut self,
        source: &mut impl Iterator<Item = C>,
    ) -> Result<Refill, conn::Error> {
        let Some(bytes) = source.next() else {
            return Ok(Refill::Exhausted);
        };
        self.push(bytes).map_err(Full::reject)?;
        Ok(Refill::Added)
    }

    fn fill(
        &mut self,
        len: usize,
        source: &mut impl Iterator<Item = C>,
    ) -> Result<bool, conn::Error> {
        while self.bytes.len() < len {
            if self.refill(source)? == Refill::Exhausted {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The next wire prefix after the decoder stopped needing more input.
    /// Oversized frames admit only their header, leaving error classification
    /// to the same decoder before any declared payload is retained.
    pub(crate) fn wire_prefix(
        &self,
        incoming: &[u8],
        max: numbers::Limit,
    ) -> Result<NonZero<usize>, conn::Error> {
        let have = self.bytes.len();
        let total = if self.preface == ingress::PrefacePhase::Magic {
            preface::CLIENT.len()
        } else {
            let prefix = self.bytes.prefix(3);
            let mut bytes = prefix.fragments().flatten().chain(incoming.iter()).copied();
            match (bytes.next(), bytes.next(), bytes.next()) {
                (Some(high), Some(middle), Some(low)) => {
                    let length = numbers::Length::from_wire(high, middle, low);
                    if length > max.length() {
                        frame::HEADER_LEN
                    } else {
                        frame::HEADER_LEN + length.into_usize()
                    }
                }
                _ => frame::HEADER_LEN,
            }
        };
        let count = total.saturating_sub(have).min(incoming.len());
        NonZero::new(count).ok_or(conn::Error::InputRange {
            offset: have,
            need: 1,
            have: total,
        })
    }

    pub(in crate::conn) fn poll_preface(
        &mut self,
        max: numbers::Limit,
        source: &mut impl Iterator<Item = C>,
    ) -> Result<Preface, conn::Error> {
        match self.preface {
            ingress::PrefacePhase::Established => Ok(Preface::Established),
            ingress::PrefacePhase::Magic => {
                if !self.fill(preface::CLIENT.len(), source)? {
                    return Ok(Preface::Missing);
                }
                let prefix = queue::Drain::try_new(&mut self.bytes, preface::CLIENT.len())
                    .map_err(conn::Error::Consume)?;
                preface::Prefix::default()
                    .read(prefix.fragments())
                    .map_err(|cause| {
                        let (_, offset, expected, actual) = cause.into_parts();
                        conn::Error::BadPreface {
                            offset,
                            expected,
                            actual,
                        }
                    })?;
                prefix.commit();
                self.preface = ingress::PrefacePhase::InitialSettings;
                Ok(Preface::Progress)
            }
            ingress::PrefacePhase::InitialSettings => Ok(self
                .next_frame(max, source)?
                .map_or(Preface::Missing, Preface::Settings)),
        }
    }

    pub(crate) fn establish(&mut self) {
        self.preface = ingress::PrefacePhase::Established;
    }

    pub(in crate::conn) fn next_frame(
        &mut self,
        max: numbers::Limit,
        source: &mut impl Iterator<Item = C>,
    ) -> Result<Option<layout::Header>, conn::Error> {
        while self.fill(frame::HEADER_LEN, source)? {
            let wire =
                queue::Array::try_new(&self.bytes.cursor(), 0).map_err(conn::Error::Input)?;
            let (header, actual, length) =
                match layout::Header::read(wire.read(&mut MaybeUninit::uninit())) {
                    Ok(header) => (Some(header), header.kind as u8, header.length),
                    Err(layout::Unknown { length, actual }) if self.is_ready() => {
                        (None, actual, length)
                    }
                    Err(error) => {
                        return Err(conn::Error::ParseError(numbers::ParseError::BadType(
                            error.actual,
                        )));
                    }
                };
            let total = frame_len(actual, length, max)?;
            if !self.fill(total, source)? {
                break;
            }
            if header.is_some() {
                return Ok(header);
            }
            self.consume(total)?;
        }
        Ok(None)
    }
}

impl<'d> FrameInput<'d, storage::Shared<resident::State<'d>>> {
    pub(crate) fn borrowed<'a, R: hold::raw::Retain<'d>>(
        &'a self,
        source: buffer::View<'a, R>,
        budget: &'a resident::Budget<'d, R::Payer>,
        consumed: &'a mut usize,
    ) -> payloads::Borrowed<'a, 'd, R> {
        payloads::Borrowed {
            source,
            budget,
            consumed,
            payloads: &self.payloads,
        }
    }
}

impl<'d, C: session::Storage + Into<storage::Shared<resident::State<'d>>>> Source<'d, C>
    for FrameInput<'d, C>
{
    fn copy<const N: usize>(&self, start: usize, target: &mut [u8; N]) -> Result<(), conn::Error> {
        queue::Array::try_new(&self.bytes.cursor(), start)
            .map_err(conn::Error::Input)?
            .copy(target);
        Ok(())
    }

    fn retain_data(&self, start: usize, len: usize) -> Result<event::DataPayload<'d>, conn::Error> {
        let have = self.bytes.len();
        let end = start.checked_add(len).ok_or(conn::Error::InputRange {
            offset: start,
            need: len,
            have,
        })?;
        let bytes =
            self.bytes
                .prefix(usize::MAX)
                .get(start..end)
                .ok_or(conn::Error::InputRange {
                    offset: start,
                    need: len,
                    have,
                })?;
        self.payloads.try_retain(bytes, &self.retention)
    }

    fn prepare(&mut self, total: usize) -> Result<Frame<'_, C>, conn::Error> {
        let prefix = queue::Drain::try_new(&mut self.bytes, total).map_err(conn::Error::Consume)?;
        Ok(Frame::Queued(prefix))
    }
}

/// A header scan bound to the same queue for ranges, reads, and progress.
pub(in crate::conn) fn continuation(
    wire: &[u8; frame::HEADER_LEN],
    max: numbers::Limit,
) -> Result<(layout::Header, usize), conn::Error> {
    let header = layout::Header::read(wire)
        .map_err(|error| conn::Error::Continuation(conn::Continuation::Type(error.actual)))?;
    let total = frame_len(header.kind as u8, header.length, max)?;
    Ok((header, total))
}
