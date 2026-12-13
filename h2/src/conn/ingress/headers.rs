use o3::buffer::pool;
use sark_core::{
    life::session,
    manifold::stream::{Boundary, Section},
    route::fault::Full,
};
use sark_http::{
    self,
    field::metadata::{
        block,
        hpack::decode,
        section::{rules, state::decode::Final, storage::Writer},
    },
    payload::compress::dynamic::{mode, plan},
};

use crate::{
    conn,
    conn::{
        HeaderPhase, build,
        ingress::{header, input},
        registry::states,
    },
    frame::{self, numbers},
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
        associated: states::Association,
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

struct Chain {
    pending: Pending,
    wire_len: usize,
}

pub(crate) struct Blocks<P: rules::Policy, K: block::Initial> {
    header_pool: pool::Growing,
    header_slots: usize,
    decoder: decode::Blocks<P, K, Chain>,
    header_cap: usize,
    connect: block::Connect,
}

fn fault(expected: HeaderPhase, actual: HeaderPhase) -> conn::Error {
    conn::Error::HeaderState(conn::HeaderState { expected, actual })
}

fn idle(actual: HeaderPhase) -> conn::Error {
    fault(HeaderPhase::Idle, actual)
}

fn active(actual: HeaderPhase) -> conn::Error {
    fault(HeaderPhase::Active, actual)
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
        self.decoder.set_max_size(maximum).map_err(idle)
    }

    pub(crate) fn pending(&self) -> Option<Pending> {
        Some(self.decoder.pending()?.pending)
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
            decoder: decode::Blocks::new(dec),
            header_cap: cap,
            connect,
        })
    }

    fn admit(used: usize, incoming: usize, limit: usize) -> Result<usize, conn::Error> {
        if used > limit || incoming > limit - used {
            return Err(conn::Error::HeaderList(Full {
                used,
                added: incoming,
                limit,
            }));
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
        let len = bytes.len();
        if len != 0 {
            self.feed_parts::<A>(len, bytes.fragments(), None)?;
        }
        input.consume()
    }

    fn start_mode(&mut self, kind: Option<block::Kind>, head: Pending) -> Result<(), conn::Error> {
        let idle = self.decoder.idle().map_err(idle)?;
        let chain = Chain {
            pending: head,
            wire_len: 0,
        };
        let Some(kind) = kind else {
            idle.skip(chain);
            return Ok(());
        };
        let lease = match self.header_pool.try_acquire() {
            Ok(Some(lease)) => lease,
            Ok(None) => {
                idle.restore();
                return Err(conn::Error::HeaderDecodeFull(Full::slots(
                    self.header_slots,
                )));
            }
            Err(cause) => {
                idle.restore();
                return Err(cause.into());
            }
        };
        idle.begin(chain, lease, kind, self.connect)
            .map_err(conn::Error::Header)
    }

    pub(crate) fn discard<C: session::Storage>(
        &mut self,
        input: header::Input<'_, '_, C>,
    ) -> Result<(), conn::Error> {
        let bytes = input.get()?;
        Self::admit(0, bytes.len(), self.header_cap)?;
        self.decoder
            .idle()
            .map_err(idle)?
            .discard(bytes.split())
            .map_err(conn::Error::Hpack)?;
        input.consume()
    }

    pub(in crate::conn) fn prepare<C: session::Storage, A: rules::Push>(
        &mut self,
        input: &header::Input<'_, '_, C>,
        kind: block::Kind,
    ) -> Result<(Final<P, K>, decode::Admission), conn::Error> {
        Self::admit(0, input.len(), self.header_cap)?;
        let bytes = input.get()?;
        let Some(lease) = self.header_pool.try_acquire()? else {
            return Err(conn::Error::HeaderDecodeFull(Full::slots(
                self.header_slots,
            )));
        };
        self.decoder
            .idle()
            .map_err(idle)?
            .decode::<A>(lease, kind, self.connect, bytes.split())
            .map_err(conn::Error::from)
    }

    pub(in crate::conn) fn feed_parts<'a, A: rules::Push>(
        &mut self,
        len: usize,
        parts: impl IntoIterator<Item = &'a [u8]>,
        count: Option<Continuation>,
    ) -> Result<(), conn::Error> {
        let mut block = self.decoder.active().map_err(active)?;
        let chain = block.metadata_mut();
        if let Some(count) = count {
            chain.pending.continuations = count;
        }
        let wire_len = match Self::admit(chain.wire_len, len, self.header_cap) {
            Ok(total) => total,
            Err(error) => {
                block.restore();
                return Err(error);
            }
        };
        chain.wire_len = wire_len;
        block.feed_all::<A>(parts).map_err(conn::Error::from)
    }

    /// Feeds one complete non-final CONTINUATION payload directly from its
    /// receive owner. Such a fragment cannot publish an event, so it needs no
    /// retained-input node once HPACK has consumed it synchronously.
    pub(crate) fn feed_direct<A: rules::Push>(
        &mut self,
        pending: Pending,
        max: numbers::Limit,
        bytes: &[u8],
    ) -> Result<Option<Continuation>, conn::Error> {
        let Some((wire, part)) = bytes.split_first_chunk::<{ frame::HEADER_LEN }>() else {
            return Ok(None);
        };
        let (header, total) = input::continuation(wire, max)?;
        if total != bytes.len() {
            return Ok(None);
        }
        let chain =
            header::continuation(header, pending.stream_id).map_err(conn::Error::Continuation)?;
        if !matches!(chain, Some(frame::Block::More)) {
            return Ok(None);
        }
        let count = pending.continuations.next()?;
        self.feed_parts::<A>(part.len(), [part], Some(count))?;
        Ok(Some(count))
    }

    pub(in crate::conn) fn finish(
        &mut self,
    ) -> Result<(Final<P, K>, decode::Admission), conn::Error> {
        self.decoder
            .active()
            .map_err(active)?
            .finish()?
            .ok_or(fault(HeaderPhase::Store, HeaderPhase::Discard))
    }

    pub(in crate::conn) fn finish_drop(&mut self) -> Result<(), conn::Error> {
        let actual = self
            .decoder
            .active()
            .map_err(active)?
            .discard()
            .map_err(conn::Error::Hpack)?;
        match actual {
            HeaderPhase::Discard => Ok(()),
            _ => Err(fault(HeaderPhase::Discard, actual)),
        }
    }
}

const _: () = {
    assert!(core::mem::size_of::<Kind>() == 8);
    assert!(core::mem::size_of::<Pending>() == 16);
};
