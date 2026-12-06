use core::{mem::MaybeUninit, ops::ControlFlow};
use dynamic::{hash, mode, plan};
use o3::buffer::pool;
use sark_http::{
    field,
    payload::{compress::dynamic, response},
};

use crate::{
    conn::{
        self, build, config,
        outputs::{self, limits, modes, wire},
    },
    frame,
    hpack::encode::{self, fields},
    stream,
};

pub(in crate::conn) mod raw;

pub(crate) struct Encoder {
    prepared: Option<Encoded>,
    encoder: encode::Encoder,
    blocks: pool::Pool,
    capacity: limits::Block,
}

pub(crate) struct Idle<'a> {
    encoder: &'a mut encode::Encoder,
}

/// One validated HPACK block waiting for exact egress admission.
struct Encoded {
    block: wire::Block,
    target: stream::Key,
    effect: stream::Sending,
}

impl Encoder {
    pub(crate) fn try_new(
        table: plan::Plan<mode::Direct>,
        capacity: limits::Block,
        layout: pool::Layout,
        seed: hash::Seed,
    ) -> Result<Self, build::Headers> {
        Ok(Self {
            prepared: None,
            encoder: encode::Encoder::try_with(
                table,
                config::Settings::DEFAULT.header_table_size as usize,
                capacity.list(),
                seed,
            )
            .map_err(build::Headers::Encoder)?,
            blocks: pool::Pool::try_from(layout).map_err(build::Headers::Blocks)?,
            capacity,
        })
    }

    pub(crate) fn idle(&mut self) -> Option<Idle<'_>> {
        if !self.is_idle() {
            return None;
        }
        Some(Idle {
            encoder: &mut self.encoder,
        })
    }

    pub(crate) fn is_idle(&self) -> bool {
        self.pending().is_none()
    }

    pub(in crate::conn) fn hpack(&self) -> &encode::Encoder {
        &self.encoder
    }

    pub(crate) fn pending(&self) -> Option<stream::Key> {
        match self.prepared.as_ref()? {
            Encoded {
                block: wire::Block::Held(_),
                target,
                ..
            } => Some(*target),
            Encoded {
                block: wire::Block::Tail(..),
                ..
            } => None,
        }
    }

    pub(in crate::conn) fn prepared(
        &mut self,
        block: wire::Block,
        target: stream::Key,
        effect: stream::Sending,
    ) {
        self.prepared = Some(Encoded {
            block,
            target,
            effect,
        });
    }

    pub(crate) fn abandon(&mut self) {
        self.encoder.discard();
        self.prepared = None;
    }

    pub(crate) fn discard(&mut self, key: stream::Key) -> ControlFlow<()> {
        if self.pending() != Some(key) {
            return ControlFlow::Break(());
        }
        self.abandon();
        ControlFlow::Continue(())
    }

    pub(in crate::conn) fn tail<'a, S: field::Source>(
        &self,
        outbound: Option<&'a mut outputs::Outbound<'_>>,
        peer: &config::Settings,
    ) -> Option<&'a mut [MaybeUninit<u8>]> {
        let out = outbound?;
        let upper = S::SECTION_SIZE?.checked_add(limits::Capacity::BLOCK_SLACK)?;
        let capacity = self.blocks.capacity().get() as usize;
        let cutoff = capacity.div_ceil(2);
        if upper > peer.max_frame_size.into_usize() || upper + frame::HEADER_LEN >= cutoff {
            return None;
        }
        let room = out.room::<modes::Buffered>()?;
        if room < capacity {
            return None;
        }
        let bytes = out.bytes.tail(capacity);
        if bytes.len() == capacity {
            Some(bytes)
        } else {
            None
        }
    }

    pub(in crate::conn) fn can_encode(&self) -> bool {
        self.blocks.available() != 0
    }

    fn span(&self) -> Result<pool::Span, conn::Error> {
        self.blocks.acquire().ok_or_else(|| {
            let limit = self.blocks.slots();
            conn::Error::HeaderEncodeFull { used: limit, limit }
        })
    }

    fn block<S: field::Source>(
        &mut self,
        source: S,
        peer: &config::Settings,
        mut wire: wire::Wire<'_>,
        method: Option<&mut response::Method>,
    ) -> Result<usize, conn::Error> {
        let capacity = self.capacity.list();
        let limit = peer
            .max_header_list_size
            .map_or(capacity, |limit| capacity.min(limit as usize));
        match self.encoder.prepare(
            source,
            &mut wire,
            limit,
            peer.enable_connect_protocol,
            method,
        ) {
            Ok(()) => Ok(wire.finish()),
            Err(fields::Error::Write(error)) => {
                self.encoder.discard();
                Err(conn::Error::HeaderWire(error))
            }
            Err(error) => {
                self.encoder.discard();
                Err(conn::Error::HeaderEncode(error))
            }
        }
    }
}

impl Idle<'_> {
    pub(crate) fn apply(self, minimum: Option<u32>, max: u32) {
        if let Some(minimum) = minimum {
            if minimum != max {
                self.encoder.set_max_size(minimum as usize);
            }
            self.encoder.set_max_size(max as usize);
        }
    }
}

const _: () = assert!(usize::BITS >= u32::BITS);
