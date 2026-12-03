use std::num::NonZero;

use o3::{
    alloc,
    buffer::{
        self, hold,
        pool::{self, owners, state},
        resident,
        segments::{self, queue},
        storage,
        write::consume::{self, Consume as _},
    },
    mem,
};
use sark_core::life::session;

use crate::{
    conn,
    conn::{
        event,
        ingress::{self, events},
        preface,
    },
    frame::{self, layout, numbers},
};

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

struct Store<'d> {
    permits: pool::Pool<state::Uninit, owners::Plain<pool::Width<1>>>,
    segments: mem::raw::Owner<
        segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    >,
}

impl<'d> Store<'d> {
    fn try_new(plan: Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            permits: pool::Pool::try_from(plan.permits)?,
            segments: segments::raw::Header::try_new(plan.segments)?,
        })
    }

    fn try_retain<C: session::Storage + Into<storage::Shared<resident::State<'d>>>>(
        &self,
        bytes: queue::Slice<'_, C>,
        policy: &hold::Retention<C>,
    ) -> Result<event::raw::DataPayload<'d>, conn::Error> {
        let permit = self.try_permit()?;
        let mut payload = event::raw::DataPayload {
            bytes: event::Buf::new(),
            permit,
        };
        unsafe {
            self.segments.get().try_bound(
                &bytes,
                policy,
                crate::INGRESS_RETENTION,
                &mut payload.bytes.root,
                &mut payload.bytes.key,
            )?;
        }
        Ok(payload)
    }

    fn try_scoped<S: hold::raw::Retain<'d> + ?Sized>(
        &self,
        view: buffer::View<'_, S>,
        budget: &resident::Budget<'d>,
        choice: bool,
    ) -> Result<event::raw::DataPayload<'d>, conn::Error> {
        let permit = self.try_permit()?;
        let mut payload = event::raw::DataPayload {
            bytes: event::Buf::new(),
            permit,
        };
        unsafe {
            self.segments.get().try_retain::<S, conn::Error>(
                view,
                budget,
                choice,
                &mut payload.bytes.root,
                &mut payload.bytes.key,
            )?;
        }
        Ok(payload)
    }

    fn try_permit(
        &self,
    ) -> Result<pool::Span<owners::Plain<pool::Width<1>>, pool::Owned, pool::Frozen>, conn::Error>
    {
        let limit = self.permits.slots();
        let used = limit - self.permits.available();
        Ok(self
            .permits
            .acquire()
            .ok_or(conn::Error::PayloadFull { used, limit })?
            .freeze())
    }
}

pub(crate) enum Frame<'a, C: session::Storage> {
    Queued(queue::Drain<'a, queue::Fifo<C>>),
    Headers(&'a mut bool),
    Borrowed {
        consumed: &'a mut usize,
        total: usize,
    },
}

pub(crate) struct Data<'a, 'd, S, B, C: session::Storage, E: event::Evidence, K: crate::Role> {
    pub(crate) frame: Frame<'a, C>,
    pub(crate) event: events::Vacant<'a, 'd, S, B, E, K>,
    pub(crate) payload: event::raw::DataPayload<'d>,
}

pub(crate) struct FrameInput<
    'd,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>> = storage::Shared,
> {
    pub(crate) bytes: queue::Fifo<C>,
    pub(in crate::conn) retention: hold::Retention<C>,
    payloads: Store<'d>,
    preface: ingress::PrefacePhase,
}

pub(crate) struct Full<C>(mem::Rejected<C, queue::Error>);

pub(crate) enum Append<C> {
    Full(Full<C>),
    Copy(hold::CopyError),
}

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
            Self::Headers(done) => *done = true,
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

    fn retain_data(
        &self,
        start: usize,
        len: usize,
    ) -> Result<event::raw::DataPayload<'d>, conn::Error>;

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

    fn prepare_data<'a, S, B, E: event::Evidence, K: crate::Role>(
        &'a mut self,
        events: &'a mut events::Events<'d, K, S, B, E>,
        start: usize,
        len: usize,
        total: usize,
    ) -> Result<Data<'a, 'd, S, B, C, E, K>, conn::Error> {
        let event = events.vacant()?;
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
        self.payloads.segments.get()
    }

    pub(in crate::conn) fn copy_frame<const N: usize>(
        &self,
        header: layout::Header,
        target: &mut [u8; N],
    ) -> Result<(), conn::Error> {
        if header.length.into_usize() != N {
            return Err(conn::Error::ParseError(numbers::ParseError::FrameSize {
                kind: header.kind,
                actual: header.length.into_usize(),
                expected: N,
            }));
        }
        self.copy(frame::HEADER_LEN, target)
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
            payloads: Store::try_new(plan)?,
            preface,
        })
    }

    pub(crate) fn append(&mut self, bytes: &[u8]) -> Result<(), Append<C>> {
        let bytes = match self.retention.try_copy(bytes) {
            Ok(bytes) => bytes,
            Err(error) => return Err(Append::Copy(error)),
        };
        self.push(bytes).map_err(Append::Full)
    }

    pub(crate) fn push(&mut self, bytes: C) -> Result<(), Full<C>> {
        self.bytes.try_push(bytes).map_err(Full)
    }

    pub(in crate::conn) fn refill(
        &mut self,
        source: &mut impl Iterator<Item = C>,
    ) -> Result<Refill, conn::Error> {
        let bytes = match source.next() {
            Some(bytes) => bytes,
            None => return Ok(Refill::Exhausted),
        };
        match self.push(bytes) {
            Ok(()) => {}
            Err(full) => return Err(full.reject()),
        }
        Ok(Refill::Added)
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
            conn::CLIENT_PREFACE.len()
        } else {
            let prefix = self.bytes.prefix(3);
            let mut bytes = prefix.fragments().flatten().chain(incoming.iter()).copied();
            match (bytes.next(), bytes.next(), bytes.next()) {
                (Some(high), Some(middle), Some(low)) => {
                    let length = numbers::Length::from_wire(high, middle, low);
                    if length.into_u32() > max.into_u32() {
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

    pub(crate) fn poll_preface<S, B, E: event::Evidence, K: crate::Role>(
        &mut self,
        events: &mut events::Events<'d, K, S, B, E>,
        max: numbers::Limit,
    ) -> Result<Preface, conn::Error> {
        use crate::conn::CLIENT_PREFACE;
        match self.preface {
            ingress::PrefacePhase::Established => Ok(Preface::Established),
            ingress::PrefacePhase::Magic => {
                let mut preface = [0; CLIENT_PREFACE.len()];
                let Some(source) = self.read()? else {
                    return Ok(Preface::Missing);
                };
                source.copy(&mut preface);
                preface::Prefix::default().read(&preface).map_err(|cause| {
                    let (_, offset, expected, actual) = cause.into_parts();
                    conn::Error::BadPreface {
                        offset,
                        expected,
                        actual,
                    }
                })?;
                let event = events.vacant()?;
                self.bytes
                    .try_consume(CLIENT_PREFACE.len())
                    .map_err(conn::Error::Consume)?;
                self.preface = ingress::PrefacePhase::InitialSettings;
                event.push_back(event::Event::PrefaceComplete);
                Ok(Preface::Progress)
            }
            ingress::PrefacePhase::InitialSettings => {
                let Some(header) = self.header()? else {
                    return Ok(Preface::Missing);
                };
                let total = frame_len(header.kind as u8, header.length, max)?;
                if self.bytes.len() < total {
                    return Ok(Preface::Missing);
                }
                Ok(Preface::Settings(header))
            }
        }
    }

    pub(crate) fn establish(&mut self) {
        self.preface = ingress::PrefacePhase::Established;
    }

    pub(crate) fn next_frame(
        &mut self,
        max: numbers::Limit,
    ) -> Result<Option<layout::Header>, conn::Error> {
        loop {
            let Some(source) = self.read()? else {
                return Ok(None);
            };
            let header = match layout::Header::assemble(source) {
                Ok(header) => header,
                Err(layout::Unknown { length, actual }) => {
                    let total = frame_len(actual, length, max)?;
                    let Ok(prefix) = queue::Drain::try_new(&mut self.bytes, total) else {
                        return Ok(None);
                    };
                    prefix.commit();
                    continue;
                }
            };
            let total = frame_len(header.kind as u8, header.length, max)?;
            return Ok((self.bytes.len() >= total).then_some(header));
        }
    }

    fn read<const N: usize>(&self) -> Result<Option<queue::Array<'_, C, N>>, conn::Error> {
        match queue::Array::try_new(&self.bytes.cursor(), 0) {
            Ok(source) => Ok(Some(source)),
            Err(bounds) if bounds.ceiling < bounds.amount => Ok(None),
            Err(bounds) => Err(conn::Error::Input(bounds)),
        }
    }

    fn header(&self) -> Result<Option<layout::Header>, conn::Error> {
        let Some(source) = self.read()? else {
            return Ok(None);
        };
        layout::Header::assemble(source)
            .map(Some)
            .map_err(|error| conn::Error::ParseError(numbers::ParseError::BadType(error.actual)))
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

    fn retain_data(
        &self,
        start: usize,
        len: usize,
    ) -> Result<event::raw::DataPayload<'d>, conn::Error> {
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

pub(crate) struct Borrowed<'a, 'd, R: hold::raw::Retain<'d>> {
    source: &'a R,
    budget: &'a resident::Budget<'d>,
    bytes: &'a [u8],
    offset: usize,
    consumed: &'a mut usize,
    payloads: &'a Store<'d>,
}

impl<'d> FrameInput<'d, storage::Shared<resident::State<'d>>> {
    pub(crate) fn borrowed<'a, R: hold::raw::Retain<'d>>(
        &'a self,
        source: &'a R,
        budget: &'a resident::Budget<'d>,
        offset: usize,
        consumed: &'a mut usize,
    ) -> Result<Borrowed<'a, 'd, R>, conn::Error> {
        let bytes = source
            .as_ref()
            .get(offset..)
            .ok_or(conn::Error::InputRange {
                offset,
                need: 0,
                have: source.as_ref().len(),
            })?;
        Ok(Borrowed {
            source,
            budget,
            bytes,
            offset,
            consumed,
            payloads: &self.payloads,
        })
    }
}

impl<'d, R: hold::raw::Retain<'d>> Source<'d, storage::Shared<resident::State<'d>>>
    for Borrowed<'_, 'd, R>
{
    fn copy<const N: usize>(&self, start: usize, target: &mut [u8; N]) -> Result<(), conn::Error> {
        let bytes = self
            .bytes
            .get(start..)
            .and_then(<[u8]>::first_chunk::<N>)
            .ok_or(conn::Error::InputRange {
                offset: start,
                need: N,
                have: self.bytes.len(),
            })?;
        *target = *bytes;
        Ok(())
    }

    fn retain_data(
        &self,
        start: usize,
        len: usize,
    ) -> Result<event::raw::DataPayload<'d>, conn::Error> {
        let end = start
            .checked_add(len)
            .filter(|end| *end <= self.bytes.len())
            .ok_or(conn::Error::InputRange {
                offset: start,
                need: len,
                have: self.bytes.len(),
            })?;
        let source = buffer::View::new(self.source)
            .try_get(self.offset + start..self.offset + end)
            .map_err(hold::Error::from)?;
        let choice = crate::INGRESS_RETENTION.can_share(source.len(), &source);
        self.payloads.try_scoped(source, self.budget, choice)
    }

    fn prepare(
        &mut self,
        total: usize,
    ) -> Result<Frame<'_, storage::Shared<resident::State<'d>>>, conn::Error> {
        consume::Error::check(total, self.bytes.len()).map_err(conn::Error::Consume)?;
        Ok(Frame::Borrowed {
            consumed: self.consumed,
            total: self.offset + total,
        })
    }
}

/// A header scan bound to the same queue for ranges, reads, and progress.
pub(crate) struct Scan<'a, C> {
    cursor: queue::Cursor<'a, C>,
}

impl<'a, C: session::Storage> Scan<'a, C> {
    pub(crate) fn new(source: &'a queue::Fifo<C>) -> Self {
        Self {
            cursor: source.cursor(),
        }
    }

    pub(crate) fn read(
        &mut self,
        offset: usize,
        max: numbers::Limit,
    ) -> Result<Option<(layout::Header, usize)>, conn::Error> {
        let source = match queue::Array::try_new(&self.cursor, offset) {
            Ok(source) => source,
            Err(bounds)
                if bounds.offset >= bounds.floor
                    && bounds.offset <= usize::MAX - frame::HEADER_LEN
                    && (bounds.offset > bounds.ceiling
                        || bounds.amount > bounds.ceiling - bounds.offset) =>
            {
                return Ok(None);
            }
            Err(bounds) => return Err(conn::Error::Input(bounds)),
        };
        let header = layout::Header::assemble(source)
            .map_err(|error| conn::Error::Continuation(conn::Continuation::Type(error.actual)))?;
        let total = frame_len(header.kind as u8, header.length, max)?;
        let end = offset.checked_add(total).ok_or(conn::Error::InputRange {
            offset,
            need: total,
            have: self.cursor.len(),
        })?;
        match self.cursor.seek(end) {
            Ok(()) => Ok(Some((header, end))),
            Err(bounds) if bounds.offset > bounds.ceiling => Ok(None),
            Err(bounds) => Err(conn::Error::Input(bounds)),
        }
    }
}
