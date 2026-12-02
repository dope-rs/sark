use std::{iter, ops};

use active::{Active, Source};
use o3::buffer::{pool, write::consume::Consume as _};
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
            state::{Selected, decode::Final},
            storage,
        },
    },
    payload::compress::dynamic::{mode, plan},
};
use state::Mode;

use crate::{
    conn,
    conn::{
        build, event,
        ingress::{
            events, header,
            input::{self, Source as _},
        },
        registry,
    },
    frame::numbers,
    stream,
};

mod active;
mod fragment;
mod state;

pub(crate) use fragment::Fragment;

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
        associated: registry::Association,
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

pub(crate) struct Blocks<P: rules::Policy, K: crate::Role> {
    header_pool: pool::Growing,
    header_slots: usize,
    decoder: Mode<P, K>,
    header_cap: usize,
    connect: block::Connect,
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

impl<P: rules::Policy, K: crate::Role> Blocks<P, K> {
    pub(crate) fn acknowledge(&mut self, maximum: usize) -> Result<(), conn::Error> {
        let (mut decoder, scratch) = self.decoder.take_idle()?;
        decoder.set_max_size(maximum);
        self.decoder = Mode::Idle(decoder, scratch);
        Ok(())
    }

    pub(crate) fn try_new(
        plan: pool::Layout,
        table: plan::Plan<mode::Staged>,
        cap: usize,
        connect: block::Connect,
    ) -> Result<Self, build::Ingress> {
        let plan = storage::try_layout::<P::Block>(plan, cap)
            .map_err(|(_, error)| build::Ingress::HeaderLayout(error))?;
        let mut dec = decode::Decoder::try_from(table, crate::hpack::INITIAL_TABLE_SIZE as usize)
            .map_err(build::Ingress::Decoder)?;
        dec.set_max_list(Some(cap));
        Ok(Self {
            header_pool: pool::Growing::try_new(plan).map_err(build::Ingress::Pool)?,
            header_slots: plan.slots() as usize,
            decoder: Mode::Idle(dec, storage::Scratch::default()),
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

    pub(crate) fn begin<
        'd,
        C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
        A: rules::Push,
    >(
        &mut self,
        kind: Option<block::Kind>,
        head: Pending,
        input: &mut header::Input<'_, '_, 'd, C>,
        part: Fragment,
    ) -> Result<(), conn::Error> {
        self.start_mode(kind, head)?;
        let bytes = input.get(part.range())?;
        self.feed_parts::<A>(bytes.len(), bytes.fragments())?;
        input.consume(part.total)
    }

    fn start_mode(&mut self, kind: Option<block::Kind>, head: Pending) -> Result<(), conn::Error> {
        let (decoder, scratch) = self.decoder.take_idle()?;
        let source = match kind {
            Some(kind) => {
                let lease = match self.header_pool.try_acquire() {
                    Ok(Some(lease)) => lease,
                    Ok(None) => {
                        self.decoder = Mode::Idle(decoder, scratch);
                        return Err(conn::Error::HeaderDecodeFull {
                            used: self.header_slots,
                            limit: self.header_slots,
                        });
                    }
                    Err(cause) => {
                        self.decoder = Mode::Idle(decoder, scratch);
                        return Err(cause.into());
                    }
                };
                let header = match decode::Header::try_new(lease, kind, self.connect, scratch) {
                    Ok(header) => header,
                    Err((scratch, cause)) => {
                        self.decoder = Mode::Idle(decoder, scratch);
                        return Err(conn::Error::Header(cause));
                    }
                };
                Source::Store(header.into_block(decoder))
            }
            None => Source::Discard(decode::Discard::new(decoder), scratch),
        };
        self.decoder = Mode::Active(Active {
            pending: head,
            source,
            wire_len: 0,
        });
        Ok(())
    }

    pub(crate) fn discard<
        'd,
        C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
    >(
        &mut self,
        input: &mut header::Input<'_, '_, 'd, C>,
        part: Fragment,
    ) -> Result<(), conn::Error> {
        let total = part.total;
        let bytes = input.get(part.range())?;
        Self::admit(0, bytes.len(), self.header_cap)?;
        let (decoder, scratch) = self.decoder.take_idle()?;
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
        self.decoder = Mode::Idle(decoder, scratch);
        input.consume(total)
    }

    pub(crate) fn prepare<
        'a,
        'd,
        C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
        A: rules::Push,
        E: event::Evidence,
    >(
        &mut self,
        input: &'a mut header::Input<'_, '_, 'd, C>,
        events: &'a mut events::Events<'d, K, Selected<P>, P::Block, E>,
        part: Fragment,
    ) -> Result<header::Prepared<'a, 'd, P, C, E, K>, conn::Error> {
        let total = part.total;
        let event = events.vacant()?;
        let (head, admit) = self.decode_all::<C, A>(input, part)?;
        let frame = input.prepare(total)?;
        Ok(header::Prepared::new(frame, event, head, admit))
    }

    pub(crate) fn feed_range<
        'd,
        C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
        A: rules::Push,
    >(
        &mut self,
        input: &input::FrameInput<'d, C>,
        range: ops::Range<usize>,
    ) -> Result<(), conn::Error> {
        let len = range.len();
        let offset = range.start;
        let bytes = input.bytes.prefix(usize::MAX).get(range).ok_or(conn::Error::InputRange {
            offset,
            need: len,
            have: input.bytes.len(),
        })?;
        self.feed_parts::<A>(len, bytes.fragments())
    }

    fn feed_parts<'a, A: rules::Push>(
        &mut self,
        len: usize,
        parts: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<(), conn::Error> {
        let active = self.decoder.take_active()?;
        let wire_len = match Self::admit(active.wire_len, len, self.header_cap) {
            Ok(wire_len) => wire_len,
            Err(error) => {
                self.decoder = Mode::Active(active);
                return Err(error);
            }
        };
        self.decoder = Mode::Active(active.decode::<A>(parts, wire_len)?);
        Ok(())
    }

    /// Feeds one complete non-final CONTINUATION payload directly from its
    /// receive owner. Such a fragment cannot publish an event, so it needs no
    /// retained-input node once HPACK has consumed it synchronously.
    pub(crate) fn feed_direct<A: rules::Push>(&mut self, part: &[u8]) -> Result<(), conn::Error> {
        self.feed_parts::<A>(part.len(), [part])
    }

    pub(crate) fn resume<
        'a,
        'd,
        C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
        A: rules::Push,
        E: event::Evidence,
    >(
        &mut self,
        input: &'a mut input::FrameInput<'d, C>,
        events: &'a mut events::Events<'d, K, Selected<P>, P::Block, E>,
        range: ops::Range<usize>,
        total: usize,
    ) -> Result<header::Prepared<'a, 'd, P, C, E, K>, conn::Error> {
        let event = events.vacant()?;
        self.feed_range::<C, A>(input, range)?;
        let active = self.decoder.take_active()?;
        let (head, admit) = match active.source {
            Source::Store(block) => {
                let (decoder, scratch, head, admit) = block.finish()?;
                self.decoder = Mode::Idle(decoder, scratch);
                (head, admit)
            }
            Source::Discard(block, scratch) => {
                let decoder = block.finish().map_err(conn::Error::Hpack)?;
                self.decoder = Mode::Idle(decoder, scratch);
                return Err(conn::Error::HeaderState(conn::HeaderState {
                    expected: conn::HeaderPhase::Store,
                    actual: conn::HeaderPhase::Discard,
                }));
            }
        };
        let frame = input.prepare(total)?;
        Ok(header::Prepared::new(frame, event, head, admit))
    }

    pub(crate) fn finish_drop<
        'd,
        C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
        A: rules::Push,
    >(
        &mut self,
        input: &mut input::FrameInput<'d, C>,
        range: ops::Range<usize>,
        total: usize,
    ) -> Result<(), conn::Error> {
        self.feed_range::<C, A>(input, range)?;
        let active = self.decoder.take_active()?;
        match active.source {
            Source::Discard(block, scratch) => {
                let decoder = block.finish().map_err(conn::Error::Hpack)?;
                self.decoder = Mode::Idle(decoder, scratch);
            }
            Source::Store(block) => {
                let (decoder, scratch) = block.discard().map_err(conn::Error::Hpack)?;
                self.decoder = Mode::Idle(decoder, scratch);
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

    pub(crate) fn pending(&self) -> Option<Pending> {
        self.decoder.active().map(|active| active.pending)
    }

    pub(crate) fn try_pending(&self) -> Result<Pending, conn::Error> {
        Ok(self.decoder.try_active()?.pending)
    }

    pub(crate) fn try_head_mut(&mut self) -> Result<&mut Pending, conn::Error> {
        Ok(&mut self.decoder.try_mut()?.pending)
    }

    fn decode_all<
        'd,
        C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
        A: rules::Push,
    >(
        &mut self,
        input: &header::Input<'_, '_, 'd, C>,
        part: Fragment,
    ) -> Result<(Final<P, K>, decode::Admission), conn::Error> {
        Self::admit(0, part.len, self.header_cap)?;
        let bytes = input.get(part.range())?;
        let lease = self
            .header_pool
            .try_acquire()?
            .ok_or(conn::Error::HeaderDecodeFull {
                used: self.header_slots,
                limit: self.header_slots,
            })?;
        let (decoder, scratch) = self.decoder.take_idle()?;
        let header = match decode::Header::try_new(lease, part.kind, self.connect, scratch) {
            Ok(header) => header,
            Err((scratch, cause)) => {
                self.decoder = Mode::Idle(decoder, scratch);
                return Err(conn::Error::Header(cause));
            }
        };
        let (first, rest) = bytes.split();
        let (decoder, scratch, head, admit) = match rest {
            None => header.decode::<A>(decoder, first)?,
            Some(rest) => header
                .into_block(decoder)
                .feed_all::<A>(iter::once(first).chain(rest))?
                .finish()?,
        };
        self.decoder = Mode::Idle(decoder, scratch);
        Ok((head, admit))
    }
}

const _: () = {
    assert!(core::mem::size_of::<Kind>() == 8);
    assert!(core::mem::size_of::<Pending>() == 16);
};
