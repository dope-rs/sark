use std::{iter, mem::MaybeUninit, ops};

use o3::{
    base::Either,
    buffer::{pool, resident, storage::Shared, write::consume::Consume as _},
    mem::{self, slot},
};
use sark_core::{
    life::session,
    manifold::stream::{Boundary, Section},
};
use sark_http::{
    self,
    field::metadata::{
        block,
        hpack::decode,
        section::{
            rules,
            state::decode::Final,
            storage::{self, Writer},
        },
    },
    payload::compress::dynamic::{mode, plan},
};

use crate::{
    conn,
    conn::{
        HeaderPhase, build,
        ingress::{header, input},
        registry,
    },
    frame::{self, layout, numbers},
    stream,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    Deliver,
    Reset(numbers::ErrorCode),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Headers {
        boundary: Boundary,
        section: Section,
        action: Action,
    },
    PushPromise {
        promised: stream::Nonzero,
        associated: registry::raw::Association,
    },
}

#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Continuation(u32);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Pending {
    pub(crate) stream_id: stream::Nonzero,
    pub(crate) kind: Kind,
    pub(crate) continuations: Continuation,
}

struct Active<P: rules::Policy, K: block::Initial> {
    pending: Pending,
    source: Source<P, K>,
    wire_len: usize,
}

enum Source<P: rules::Policy, K: block::Initial> {
    Store(decode::Block<P, K>),
    Discard(decode::Discard, storage::Scratch),
}

type Idle = (decode::Decoder, storage::Scratch);
type Mode<P, K> = Either<Idle, Active<P, K>>;
type Taken<'a, T, P, K> = (T, mem::raw::Vacant<'a, Mode<P, K>>);

pub(crate) struct Blocks<P: rules::Policy, K: block::Initial> {
    header_pool: pool::Growing,
    header_slots: usize,
    decoder: mem::raw::Storage<Mode<P, K>>,
    header_cap: usize,
    connect: block::Connect,
}

fn fault(expected: HeaderPhase, actual: HeaderPhase) -> conn::Error {
    conn::Error::HeaderState(conn::HeaderState { expected, actual })
}

fn take_idle<P: rules::Policy, K: block::Initial>(
    store: &mut mem::raw::Storage<Mode<P, K>>,
) -> Result<Taken<'_, Idle, P, K>, conn::Error> {
    let (mode, slot) = store
        .occupied()
        .ok_or(fault(HeaderPhase::Idle, HeaderPhase::Failed))?
        .take();
    match mode {
        Either::Left(idle) => Ok((idle, slot)),
        Either::Right(active) => {
            slot.insert(Either::Right(active));
            Err(fault(HeaderPhase::Idle, HeaderPhase::Active))
        }
    }
}

fn take_active<P: rules::Policy, K: block::Initial>(
    store: &mut mem::raw::Storage<Mode<P, K>>,
) -> Result<Taken<'_, Active<P, K>, P, K>, conn::Error> {
    let (mode, slot) = store
        .occupied()
        .ok_or(fault(HeaderPhase::Active, HeaderPhase::Failed))?
        .take();
    match mode {
        Either::Right(active) => Ok((active, slot)),
        Either::Left(idle) => {
            slot.insert(Either::Left(idle));
            Err(fault(HeaderPhase::Active, HeaderPhase::Idle))
        }
    }
}

impl Continuation {
    const LIMIT: u32 = 64;
    pub(crate) const ZERO: Self = Self(0);

    pub(crate) fn next(self) -> Result<Self, conn::Error> {
        let actual = self.0 + 1;
        if actual > Self::LIMIT {
            return Err(conn::Error::Continuation(conn::Continuation::Limit {
                actual,
                limit: Self::LIMIT,
            }));
        }
        Ok(Self(actual))
    }
}

impl<P: rules::Policy, K: block::Initial> Blocks<P, K> {
    pub(crate) fn acknowledge(&mut self, maximum: usize) -> Result<(), conn::Error> {
        match self.decoder.get_mut() {
            Some(Either::Left((decoder, _))) => {
                decoder.set_max_size(maximum);
                Ok(())
            }
            Some(Either::Right(_)) => Err(fault(HeaderPhase::Idle, HeaderPhase::Active)),
            None => Err(fault(HeaderPhase::Idle, HeaderPhase::Failed)),
        }
    }

    pub(crate) fn pending(&self) -> Option<Pending> {
        match self.decoder.get()? {
            Either::Right(active) => Some(active.pending),
            Either::Left(_) => None,
        }
    }

    pub(crate) fn try_pending(&self) -> Result<Pending, conn::Error> {
        match self.decoder.get() {
            Some(Either::Right(active)) => Ok(active.pending),
            Some(Either::Left(_)) => Err(fault(HeaderPhase::Active, HeaderPhase::Idle)),
            None => Err(fault(HeaderPhase::Active, HeaderPhase::Failed)),
        }
    }

    pub(crate) fn try_head_mut(&mut self) -> Result<&mut Pending, conn::Error> {
        match self.decoder.get_mut() {
            Some(Either::Right(active)) => Ok(&mut active.pending),
            Some(Either::Left(_)) => Err(fault(HeaderPhase::Active, HeaderPhase::Idle)),
            None => Err(fault(HeaderPhase::Active, HeaderPhase::Failed)),
        }
    }

    pub(crate) fn try_new(
        plan: pool::Layout,
        table: plan::Plan<mode::Staged>,
        cap: usize,
        connect: block::Connect,
    ) -> Result<Self, build::Ingress> {
        let plan = Writer::<P::Block>::try_layout(plan, cap)
            .map_err(|failure| build::Ingress::HeaderLayout(failure.1))?;
        let mut dec = decode::Decoder::try_from(table, crate::hpack::INITIAL_TABLE_SIZE as usize)
            .map_err(build::Ingress::Decoder)?;
        dec.set_max_list(Some(cap));
        Ok(Self {
            header_pool: pool::Growing::try_new(plan).map_err(build::Ingress::Pool)?,
            header_slots: plan.slots() as usize,
            decoder: mem::raw::Storage::filled(
                Either::Left((dec, storage::Scratch::default())),
                (),
            ),
            header_cap: cap,
            connect,
        })
    }

    fn admit(used: usize, incoming: usize, limit: usize) -> Result<usize, conn::Error> {
        if used > limit || incoming > limit - used {
            return Err(conn::Error::HeaderList {
                used,
                incoming,
                limit,
            });
        }
        Ok(used + incoming)
    }

    pub(crate) fn begin<C: session::Storage, A: rules::Push>(
        &mut self,
        kind: Option<block::Kind>,
        head: Pending,
        input: header::Input<'_, '_, C>,
    ) -> Result<(), conn::Error> {
        self.start_mode(kind, head)?;
        let bytes = input.get()?;
        self.feed_parts::<A, _>(bytes.len(), bytes.fragments(), None, ())?;
        input.consume()
    }

    fn start_mode(&mut self, kind: Option<block::Kind>, head: Pending) -> Result<(), conn::Error> {
        let ((decoder, scratch), slot) = take_idle(&mut self.decoder)?;
        let source = match kind {
            Some(kind) => {
                let lease = match self.header_pool.try_acquire() {
                    Ok(Some(lease)) => lease,
                    Ok(None) => {
                        slot.insert(Either::Left((decoder, scratch)));
                        return Err(conn::Error::HeaderDecodeFull {
                            used: self.header_slots,
                            limit: self.header_slots,
                        });
                    }
                    Err(cause) => {
                        slot.insert(Either::Left((decoder, scratch)));
                        return Err(cause.into());
                    }
                };
                let header = match decode::Header::try_new(lease, kind, self.connect, scratch) {
                    Ok(header) => header,
                    Err((scratch, cause)) => {
                        slot.insert(Either::Left((decoder, scratch)));
                        return Err(conn::Error::Header(cause));
                    }
                };
                Source::Store(header.into_block(decoder))
            }
            None => Source::Discard(decode::Discard::new(decoder), scratch),
        };
        slot.insert(Either::Right(Active {
            pending: head,
            source,
            wire_len: 0,
        }));
        Ok(())
    }

    pub(crate) fn discard<C: session::Storage>(
        &mut self,
        input: header::Input<'_, '_, C>,
    ) -> Result<(), conn::Error> {
        let bytes = input.get()?;
        Self::admit(0, bytes.len(), self.header_cap)?;
        let ((decoder, scratch), slot) = take_idle(&mut self.decoder)?;
        let (first, rest) = bytes.split();
        let decoded = match rest {
            None => decoder.discard(first),
            Some(rest) => {
                match decode::Discard::new(decoder).feed_all(iter::once(first).chain(rest)) {
                    Ok(block) => block.finish(),
                    Err(cause) => Err(cause),
                }
            }
        };
        let decoder = decoded.map_err(conn::Error::Hpack)?;
        slot.insert(Either::Left((decoder, scratch)));
        input.consume()
    }

    pub(in crate::conn) fn prepare<C: session::Storage, A: rules::Push>(
        &mut self,
        input: &header::Input<'_, '_, C>,
        kind: block::Kind,
    ) -> Result<(Final<P, K>, decode::Admission), conn::Error> {
        Self::admit(0, input.len(), self.header_cap)?;
        let bytes = input.get()?;
        let lease = self
            .header_pool
            .try_acquire()?
            .ok_or(conn::Error::HeaderDecodeFull {
                used: self.header_slots,
                limit: self.header_slots,
            })?;
        let ((decoder, scratch), slot) = take_idle(&mut self.decoder)?;
        let header = match decode::Header::try_new(lease, kind, self.connect, scratch) {
            Ok(header) => header,
            Err((scratch, cause)) => {
                slot.insert(Either::Left((decoder, scratch)));
                return Err(conn::Error::Header(cause));
            }
        };
        let (first, rest) = bytes.split();
        Ok(match rest {
            None => {
                let mut place = MaybeUninit::uninit();
                let header = slot::raw::Vacant::new(&mut place).insert(header);
                decode::Header::decode::<A>(header, decoder, first, slot)?
            }
            Some(rest) => header
                .into_block(decoder)
                .feed_all::<A>(iter::once(first).chain(rest))?
                .finish(slot)?,
        })
    }

    pub(crate) fn feed_range<
        'd,
        C: session::Storage + Into<Shared<resident::State<'d>>>,
        A: rules::Push,
    >(
        &mut self,
        input: &input::FrameInput<'d, C>,
        range: ops::Range<usize>,
    ) -> Result<(), conn::Error> {
        let len = range.len();
        let offset = range.start;
        let bytes = input
            .bytes
            .prefix(usize::MAX)
            .get(range)
            .ok_or(conn::Error::InputRange {
                offset,
                need: len,
                have: input.bytes.len(),
            })?;
        self.feed_parts::<A, _>(len, bytes.fragments(), None, ())
    }

    fn feed_parts<'a, A: rules::Push, Done>(
        &mut self,
        len: usize,
        parts: impl IntoIterator<Item = &'a [u8]>,
        count: Option<Continuation>,
        done: Done,
    ) -> Result<Done, conn::Error> {
        let (mut active, slot) = take_active(&mut self.decoder)?;
        if let Some(count) = count {
            active.pending.continuations = count;
        }
        active.wire_len = match Self::admit(active.wire_len, len, self.header_cap) {
            Ok(wire_len) => wire_len,
            Err(error) => {
                slot.insert(Either::Right(active));
                return Err(error);
            }
        };
        active.source = match active.source {
            Source::Store(block) => Source::Store(block.feed_all::<A>(parts)?),
            Source::Discard(block, scratch) => {
                Source::Discard(block.feed_all(parts).map_err(conn::Error::Hpack)?, scratch)
            }
        };
        slot.insert(Either::Right(active));
        Ok(done)
    }

    /// Feeds one complete non-final CONTINUATION payload directly from its
    /// receive owner. Such a fragment cannot publish an event, so it needs no
    /// retained-input node once HPACK has consumed it synchronously.
    pub(crate) fn feed_direct<A: rules::Push>(
        &mut self,
        pending: Pending,
        max: numbers::Limit,
        bytes: &[u8],
    ) -> Result<bool, conn::Error> {
        let Some((wire, part)) = bytes.split_first_chunk::<{ frame::HEADER_LEN }>() else {
            return Ok(false);
        };
        let header = layout::Header::read(wire)
            .map_err(|error| conn::Error::Continuation(conn::Continuation::Type(error.actual)))?;
        let total = input::frame_len(header.kind as u8, header.length, max)?;
        if total != bytes.len() {
            return Ok(false);
        }
        let chain =
            header::continuation(header, pending.stream_id).map_err(conn::Error::Continuation)?;
        if matches!(chain, frame::Block::End) {
            return Ok(false);
        }
        let count = pending.continuations.next()?;
        self.feed_parts::<A, _>(part.len(), [part], Some(count), true)
    }

    pub(in crate::conn) fn resume<
        'd,
        C: session::Storage + Into<Shared<resident::State<'d>>>,
        A: rules::Push,
    >(
        &mut self,
        input: &input::FrameInput<'d, C>,
        range: ops::Range<usize>,
    ) -> Result<(Final<P, K>, decode::Admission), conn::Error> {
        self.feed_range::<C, A>(input, range)?;
        let (active, slot) = take_active(&mut self.decoder)?;
        match active.source {
            Source::Store(block) => block.finish(slot).map_err(conn::Error::from),
            Source::Discard(block, scratch) => {
                let decoder = block.finish().map_err(conn::Error::Hpack)?;
                slot.insert(Either::Left((decoder, scratch)));
                Err(conn::Error::HeaderState(conn::HeaderState {
                    expected: conn::HeaderPhase::Store,
                    actual: conn::HeaderPhase::Discard,
                }))
            }
        }
    }

    pub(crate) fn finish_drop<
        'd,
        C: session::Storage + Into<Shared<resident::State<'d>>>,
        A: rules::Push,
    >(
        &mut self,
        input: &mut input::FrameInput<'d, C>,
        range: ops::Range<usize>,
        total: usize,
    ) -> Result<(), conn::Error> {
        self.feed_range::<C, A>(input, range)?;
        let (active, slot) = take_active(&mut self.decoder)?;
        match active.source {
            Source::Discard(block, scratch) => {
                let decoder = block.finish().map_err(conn::Error::Hpack)?;
                slot.insert(Either::Left((decoder, scratch)));
            }
            Source::Store(block) => {
                let (decoder, scratch) = block.discard().map_err(conn::Error::Hpack)?;
                slot.insert(Either::Left((decoder, scratch)));
                return Err(conn::Error::HeaderState(conn::HeaderState {
                    expected: conn::HeaderPhase::Discard,
                    actual: conn::HeaderPhase::Store,
                }));
            }
        }
        input
            .bytes
            .try_consume(total)
            .map_err(conn::Error::Consume)?;
        Ok(())
    }
}

const _: () = {
    assert!(core::mem::size_of::<Kind>() == 8);
    assert!(core::mem::size_of::<Pending>() == 16);
};
