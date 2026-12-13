use core::{num::NonZero, ops::ControlFlow};
use dynamic::{hash, mode, plan};
use o3::{
    base::Either,
    buffer::{
        bytes::window::reserve,
        pool, resident, segments, storage,
        write::{self, Sink as _, SpareExt as _, consume},
    },
    mem::slot,
};
use sark_core::http::{
    field,
    payload::{compress::dynamic, response},
};
use sark_core::manifold::stream::Boundary;
use sark_core::route::fault::Full;

use crate::{
    block::Initial,
    conn::{
        self, build, config,
        machine::streams::Writer,
        outputs::{self, limits, payloads, wire},
    },
    frame::{self, numbers::Limit},
    hpack::encode::{self, fields},
    stream,
};

pub(crate) struct Encoder {
    prepared: Prepared,
    encoder: encode::Encoder,
    blocks: pool::Pool,
    capacity: limits::Block,
}

impl Unpin for Encoder {}

pub(crate) struct Idle<'a> {
    encoder: &'a mut encode::Encoder,
}

type Deferred = (stream::Sending, conn::InlineData);
type Prepared = slot::Sum<slot::Fork<slot::Leaf<Deferred>, slot::Leaf<Encoded>>>;

/// One validated HPACK block waiting for exact egress admission.
struct Encoded {
    held: storage::NonEmpty<pool::Span>,
    target: crate::Key,
    effect: stream::Sending,
}

const _: () = assert!(size_of::<Prepared>() == size_of::<Encoded>() + size_of::<usize>());

impl Encoder {
    pub(crate) fn try_new(
        table: plan::Plan<mode::Direct>,
        capacity: limits::Block,
        layout: pool::Layout,
        seed: hash::Seed,
    ) -> Result<Self, build::Headers> {
        Ok(Self {
            prepared: Prepared::default(),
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

    pub(crate) fn pending(&self) -> Option<crate::Key> {
        match self.prepared.read()?.split() {
            Either::Left(_) => None,
            Either::Right(block) => Some(block.get().target),
        }
    }

    pub(in crate::conn) fn defer(&mut self, effect: stream::Sending, body: conn::InlineData) {
        self.prepared = Prepared::new::<slot::Left<()>>((effect, body));
    }

    pub(crate) fn abandon(&mut self) {
        self.encoder.discard();
        self.prepared = Prepared::default();
    }

    pub(crate) fn discard(&mut self, key: crate::Key) -> ControlFlow<()> {
        if self.pending() != Some(key) {
            return ControlFlow::Break(());
        }
        self.abandon();
        ControlFlow::Continue(())
    }

    pub(in crate::conn) fn can_encode(&self) -> bool {
        self.blocks.available() != 0
    }

    fn span(&self) -> Result<pool::Span, conn::Error> {
        let Some(span) = self.blocks.acquire() else {
            return Err(conn::Error::HeaderEncodeFull(Full::slots(
                self.blocks.slots(),
            )));
        };
        Ok(span)
    }

    fn block<'a, S: field::Source>(
        &mut self,
        source: S,
        peer: &config::Settings,
        frames: &wire::Frames,
        bytes: write::raw::Spare<'a>,
        method: Option<&mut response::Method>,
    ) -> Result<write::raw::Spare<'a>, conn::Error> {
        let mut wire = frames.wire(bytes).map_err(conn::Error::HeaderWire)?;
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

pub(in crate::conn) fn tail<'a, S: field::Source>(
    headers: &Encoder,
    outbound: Option<&'a mut outputs::Outbound<'_>>,
    peer: &config::Settings,
    body: usize,
) -> Option<reserve::Tail<'a>> {
    let out = outbound?;
    let upper = S::SECTION_SIZE?.checked_add(limits::Capacity::BLOCK_SLACK)?;
    let capacity = headers.blocks.capacity().get() as usize;
    if upper > Limit::DEFAULT.into_usize() && upper > peer.max_frame_size.into_usize() {
        return None;
    }
    let block = 2 * (upper + frame::HEADER_LEN);
    if capacity <= block {
        return None;
    }
    let extent = if body == 0 { capacity } else { block + body };
    out.bytes.try_tail(extent, outputs::withheld(out)?)
}

pub(in crate::conn) fn prepare<S: field::Source>(
    headers: &mut Encoder,
    outbound: Option<&mut outputs::Outbound<'_>>,
    source: S,
    peer: &config::Settings,
    target: crate::Key,
    effect: stream::Sending,
) -> Result<(), conn::Error> {
    let frames = wire::Frames::new(peer.max_frame_size, target.id(), effect.boundary());

    let held = if let Some(mut bytes) = tail::<S>(headers, outbound, peer, 0)
        && headers.can_encode()
    {
        let cutoff = bytes.capacity().div_ceil(2);
        let wire = headers.block(source, peer, &frames, bytes.spare(0), None)?;
        if wire.len() < cutoff {
            write::Commit::commit(wire);
            bytes.defer();
            headers.defer(effect, None);
            return Ok(());
        }
        let mut span = headers.span()?;
        span.write_slice(wire.as_ref())
            .map_err(conn::Error::HeaderWire)?;
        positive(span)
    } else {
        let span = headers.span()?;
        held(headers, span, source, peer, &frames, None)?
    };
    headers.prepared = Prepared::new::<slot::Right<()>>(Encoded {
        held,
        target,
        effect,
    });
    Ok(())
}

pub(in crate::conn) fn inline<S: field::Source>(
    headers: &mut Encoder,
    bytes: &mut reserve::Tail<'_>,
    source: S,
    peer: &config::Settings,
    frames: &wire::Frames,
    body: usize,
) -> Result<(), conn::Error> {
    let wire = headers.block(source, peer, frames, bytes.spare(body), None)?;
    write::Commit::commit(wire);
    Ok(())
}

fn positive(span: pool::Span) -> storage::NonEmpty<pool::Span> {
    let Ok(held) = storage::NonEmpty::try_new(span) else {
        unreachable!("headers")
    };
    held
}

fn held<S: field::Source>(
    headers: &mut Encoder,
    mut span: pool::Span,
    source: S,
    peer: &config::Settings,
    frames: &wire::Frames,
    method: Option<&mut response::Method>,
) -> Result<storage::NonEmpty<pool::Span>, conn::Error> {
    let wire = headers.block(source, peer, frames, span.spare(), method)?;
    write::Commit::commit(wire);
    Ok(positive(span))
}

type Destination<'a, 'd> = (payloads::Entry<'a, 'd>, payloads::Mark, NonZero<usize>);

fn admit<'a, 'd>(
    blocks: &pool::Pool,
    outbound: &'a mut outputs::Outbound<'d>,
    held: &storage::NonEmpty<pool::Span>,
) -> Result<ControlFlow<outputs::Full, Option<Destination<'a, 'd>>>, conn::Error> {
    let len = held.len();
    let wire_len = len.get();
    let full = if wire_len >= blocks.capacity().get().div_ceil(2) as usize {
        if let Err(full) = outbound.room(wire_len) {
            full
        } else {
            let mark = outbound.head.after(outbound.bytes.len());
            let slot = outbound
                .payloads
                .try_reserve(u64::MAX)
                .map_err(conn::Error::Egress)?;
            return Ok(ControlFlow::Continue(Some((slot, mark, len))));
        }
    } else {
        match outbound.try_append([held.as_ref()]) {
            Ok(output) => {
                output.commit();
                return Ok(ControlFlow::Continue(None));
            }
            Err(full) => full,
        }
    };
    consume::Error::check(wire_len, outbound.limit()).map_err(conn::Error::HeaderWire)?;
    Ok(ControlFlow::Break(full))
}

fn publish(
    encoder: &mut encode::Encoder,
    stream: crate::Key,
    held: storage::NonEmpty<pool::Span>,
    grant: Option<Destination<'_, '_>>,
) {
    if let Some((slot, mark, len)) = grant {
        let held = storage::NonEmpty::<storage::Shared>::from(held);
        let body = storage::NonEmpty::<storage::Shared<resident::State<'_>>>::from(held);
        slot.wire(stream, mark, len, segments::raw::Data::from(body));
    }
    encoder.apply();
}

pub(in crate::conn) fn commit<R: Initial>(
    writer: &mut Writer<'_, '_, R, true>,
) -> Result<ControlFlow<outputs::Full, Deferred>, conn::Error> {
    let outputs::Egress { headers, outbound } = writer.egress();
    let Ok(selected) = headers.prepared.edit() else {
        unreachable!("headers")
    };
    let mut selected = match selected.split() {
        Either::Left(tail) => {
            outbound.bytes.publish();
            headers.encoder.apply();
            return Ok(ControlFlow::Continue(tail.withdraw().into_inner()));
        }
        Either::Right(held) => held,
    };
    let grant = match admit(&headers.blocks, outbound, &selected.get_mut().held) {
        Ok(ControlFlow::Continue(grant)) => grant,
        Ok(ControlFlow::Break(full)) => return Ok(ControlFlow::Break(full)),
        Err(error) => {
            headers.encoder.discard();
            drop(selected.withdraw());
            return Err(error);
        }
    };
    let Encoded {
        held,
        target,
        effect,
    } = selected.withdraw().into_inner();
    publish(&mut headers.encoder, target, held, grant);
    Ok(ControlFlow::Continue((effect, None)))
}

pub(in crate::conn) fn encode<S: field::Source>(
    headers: &mut Encoder,
    outbound: &mut outputs::Outbound<'_>,
    stream: crate::Key,
    source: S,
    boundary: Boundary,
    peer: &config::Settings,
) -> Result<response::Method, conn::Error> {
    let span = headers.span()?;
    if !headers.is_idle() {
        return Err(conn::Error::HeaderBusy);
    }
    let frames = wire::Frames::new(peer.max_frame_size, stream.id(), boundary);
    let mut method = response::Method::Other;
    let held = held(headers, span, source, peer, &frames, Some(&mut method))?;
    let cause = match admit(&headers.blocks, outbound, &held) {
        Ok(ControlFlow::Continue(grant)) => {
            publish(&mut headers.encoder, stream, held, grant);
            return Ok(method);
        }
        Ok(ControlFlow::Break(full)) => full.into(),
        Err(error) => error,
    };
    headers.encoder.discard();
    Err(cause)
}
