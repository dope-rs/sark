use core::{
    mem::{ManuallyDrop, MaybeUninit},
    num::NonZero,
    ops::ControlFlow,
    ptr::{self, NonNull},
};

use dynamic::{hash, mode, plan, table::delta};
use o3::buffer::{
    pool, resident, segments, storage,
    write::{self, Sink as _, consume},
};
use sark_core::manifold::stream::Boundary;
use sark_http::{
    self, field,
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
pub struct Encoded {
    block: wire::Block,
    target: stream::Key,
    effect: stream::Sending,
}

impl Encoded {
    pub(crate) fn stream(&self) -> stream::Key {
        self.target
    }

    /// # Safety
    /// selected is this owner's unique live prepared field. No whole-owner
    /// reference may be created until this operation returns.
    pub(crate) unsafe fn discard(owner: *mut Encoder, selected: NonNull<Encoded>) {
        unsafe { &mut *ptr::addr_of_mut!((*owner).encoder) }.discard();
        unsafe {
            ptr::drop_in_place(selected.as_ptr());
            ptr::addr_of_mut!((*owner).prepared).write(None);
        }
    }

    /// # Safety
    /// The selected field belongs to this encoder. A ring draft still owns the original
    /// uninterrupted connection loan and its initialized unpublished tail. Pressure retains a pooled block.
    pub(crate) unsafe fn commit(
        owner: *mut Encoder,
        outbound: &mut outputs::Outbound<'_>,
        selected: NonNull<Encoded>,
    ) -> Result<ControlFlow<outputs::Full, stream::Sending>, conn::Error> {
        let stream = unsafe { selected.as_ref() }.stream();
        let block = unsafe { ptr::addr_of_mut!((*selected.as_ptr()).block) };
        match unsafe { Encoder::publish(owner, outbound, stream, block) } {
            Ok(ControlFlow::Break(full)) => Ok(ControlFlow::Break(full)),
            Ok(ControlFlow::Continue(())) => {
                let effect = unsafe { ptr::addr_of!((*selected.as_ptr()).effect).read() };
                unsafe { ptr::addr_of_mut!((*owner).prepared).write(None) };
                Ok(ControlFlow::Continue(effect))
            }
            Err(error) => {
                unsafe {
                    ptr::drop_in_place(ptr::addr_of_mut!((*selected.as_ptr()).effect));
                    ptr::addr_of_mut!((*owner).prepared).write(None);
                }
                Err(error)
            }
        }
    }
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

    pub(crate) fn select(&mut self, key: stream::Key) -> Option<NonNull<Encoded>> {
        let encoded = self.prepared.as_mut()?;
        if encoded.stream() != key || matches!(encoded.block, wire::Block::Tail(_)) {
            return None;
        }
        Some(NonNull::from(encoded))
    }

    pub(crate) fn pending(&self) -> Option<stream::Key> {
        match self.prepared.as_ref()? {
            Encoded {
                block: wire::Block::Held(_),
                target,
                ..
            } => Some(*target),
            Encoded {
                block: wire::Block::Tail(_),
                ..
            } => None,
        }
    }

    pub(crate) fn discard(&mut self, key: stream::Key) -> ControlFlow<()> {
        let owner = ptr::from_mut(self);
        // SAFETY: this exclusive owner has no outstanding selected loan.
        let Some(selected) = (unsafe { &mut *owner }).select(key) else {
            return ControlFlow::Break(());
        };
        // SAFETY: select issued this owner's sole live field loan.
        unsafe { Encoded::discard(owner, selected) };
        ControlFlow::Continue(())
    }

    pub(crate) fn prepare<S: field::Source>(
        &mut self,
        outbound: Option<&mut outputs::Outbound<'_>>,
        source: S,
        peer: &config::Settings,
        target: stream::raw::Marked,
        effect: stream::Sending,
    ) -> Result<NonNull<Encoded>, conn::Error> {
        if !self.is_idle() {
            let _span = self.span()?;
            return Err(conn::Error::HeaderBusy);
        }
        let frames = wire::Frames::new(peer.max_frame_size, target);
        let block = if let Some((bytes, cutoff)) = self.tail::<S>(outbound, peer) {
            // SAFETY: the full physical codec capacity was admitted and includes this header.
            let (first, rest) = unsafe { bytes.split_at_mut_unchecked(frame::HEADER_LEN) };
            first.write_copy_of_slice(&frames.first);
            let mut count = frame::HEADER_LEN as u32;
            // SAFETY: the exact same exclusive tail is bounded by the pool's u32 capacity.
            let spare = unsafe { write::raw::Spare::from_parts(rest, &mut count) };
            let last = self.block(source, peer, frames.wire(spare), None)?;
            // SAFETY: this count includes the first nine initialized frame bytes.
            let extent = unsafe { NonZero::new_unchecked(count) };
            let len = count as usize;
            // SAFETY: the first header and committed HPACK sink initialized this exact prefix.
            let bytes = unsafe { bytes.get_unchecked_mut(..len).assume_init_mut() };
            if len < cutoff {
                unsafe { frames.finish(bytes, last) };
                wire::Block::Tail(extent)
            } else {
                let mut held =
                    storage::NonEmpty::<pool::Span>::try_append(self.span()?, &frames.first)
                        .map_err(conn::Error::HeaderWire)?;
                let mut spare = write::raw::Spare::from(&mut held);
                spare
                    .write_slice(&bytes[frame::HEADER_LEN..])
                    .map_err(conn::Error::HeaderWire)?;
                write::Commit::commit(spare);
                unsafe { frames.finish(&mut held, last) };
                wire::Block::Held(held)
            }
        } else {
            let span = self.span()?;
            self.held(span, source, peer, frames, None)?
        };
        Ok(NonNull::from(self.prepared.insert(Encoded {
            block,
            target: target.key(),
            effect,
        })))
    }

    fn tail<'a, S: field::Source>(
        &self,
        outbound: Option<&'a mut outputs::Outbound<'_>>,
        peer: &config::Settings,
    ) -> Option<(&'a mut [MaybeUninit<u8>], usize)> {
        let out = outbound?;
        let upper = S::SECTION_SIZE?.checked_add(limits::Capacity::BLOCK_SLACK)?;
        let capacity = self.blocks.capacity().get() as usize;
        let cutoff = capacity.div_ceil(2);
        if upper > peer.max_frame_size.into_usize() || upper + frame::HEADER_LEN >= cutoff {
            return None;
        }
        let room = out.room::<modes::Buffered>()?;
        if room < capacity || self.blocks.available() == 0 {
            return None;
        }
        let bytes = out.bytes.tail(capacity);
        if bytes.len() == capacity {
            Some((bytes, cutoff))
        } else {
            None
        }
    }

    fn span(&self) -> Result<pool::Span, conn::Error> {
        self.blocks.acquire().ok_or_else(|| {
            let limit = self.blocks.slots();
            conn::Error::HeaderEncodeFull { used: limit, limit }
        })
    }

    fn held<S: field::Source>(
        &mut self,
        span: pool::Span,
        source: S,
        peer: &config::Settings,
        frames: wire::Frames,
        method: Option<&mut response::Method>,
    ) -> Result<wire::Block, conn::Error> {
        let mut bytes = storage::NonEmpty::<pool::Span>::try_append(span, &frames.first)
            .map_err(conn::Error::HeaderWire)?;
        let last = self.block(
            source,
            peer,
            frames.wire(write::raw::Spare::from(&mut bytes)),
            method,
        )?;
        unsafe { frames.finish(&mut bytes, last) };
        Ok(wire::Block::Held(bytes))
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

    fn apply(encoder: &mut encode::Encoder) {
        // SAFETY: the same finished journal remains exclusive until publication.
        unsafe { delta::raw::apply(encoder) };
        encoder.finish_block();
    }

    /// # Safety
    /// block is initialized, exclusively held, and belongs to owner's finished
    /// journal. Continue and Err consume it; Break leaves it initialized.
    unsafe fn publish(
        owner: *mut Self,
        outbound: &mut outputs::Outbound<'_>,
        stream: stream::Key,
        block: *mut wire::Block,
    ) -> Result<ControlFlow<outputs::Full>, conn::Error> {
        let encoder = unsafe { &mut *ptr::addr_of_mut!((*owner).encoder) };
        let held = match unsafe { &mut *block } {
            wire::Block::Tail(len) => {
                // SAFETY: only the uninterrupted exclusive writer may select a Tail.
                // Preparation initialized this admitted suffix of the same unchanged ring.
                unsafe { outbound.bytes.publish(len.get() as usize) };
                Self::apply(encoder);
                return Ok(ControlFlow::Continue(()));
            }
            wire::Block::Held(held) => ptr::from_mut(held),
        };
        let positive = unsafe { &*held }.len();
        let wire_len = positive.get();
        let capacity = unsafe { &*ptr::addr_of!((*owner).blocks) }.capacity();
        let full = if wire_len >= capacity.get().div_ceil(2) as usize {
            if !outbound
                .room::<modes::Retained>()
                .is_some_and(|room| wire_len <= room)
            {
                outbound.full::<modes::Retained>(wire_len)
            } else {
                let mark = outbound.head.after(outbound.bytes.len());
                let mut slot = match outbound.payloads.try_reserve(u64::MAX) {
                    Ok(slot) => slot,
                    Err(error) => {
                        encoder.discard();
                        unsafe { ptr::drop_in_place(block) };
                        return Err(conn::Error::Egress(error));
                    }
                };
                unsafe {
                    slot.wire_body()
                        .write(segments::raw::Data::from(storage::NonEmpty::<
                            storage::Shared<resident::State<'_>>,
                        >::from(
                            storage::NonEmpty::<storage::Shared>::from(held.read()),
                        )));
                    slot.publish_wire(stream, mark, positive);
                }
                Self::apply(encoder);
                return Ok(ControlFlow::Continue(()));
            }
        } else {
            match outbound.try_append([unsafe { &*held }.as_ref()]) {
                Ok(output) => {
                    output.commit();
                    Self::apply(encoder);
                    unsafe { ptr::drop_in_place(block) };
                    return Ok(ControlFlow::Continue(()));
                }
                Err(full) => full,
            }
        };
        if let Err(error) = consume::Error::check(wire_len, outbound.limit()) {
            encoder.discard();
            unsafe { ptr::drop_in_place(block) };
            return Err(conn::Error::HeaderWire(error));
        }
        Ok(ControlFlow::Break(full))
    }

    pub(crate) fn encode<S: field::Source>(
        &mut self,
        outbound: &mut outputs::Outbound<'_>,
        stream: stream::Key,
        source: S,
        boundary: Boundary,
        peer: &config::Settings,
    ) -> Result<response::Method, conn::Error> {
        let span = self.span()?;
        if !self.is_idle() {
            return Err(conn::Error::HeaderBusy);
        }
        let target = stream::raw::Marked::new(stream, matches!(boundary, Boundary::End));
        let frames = wire::Frames::new(peer.max_frame_size, target);
        let mut method = response::Method::Other;
        let block = self.held(span, source, peer, frames, Some(&mut method))?;
        let mut block = ManuallyDrop::new(block);
        // SAFETY: this local block came from the same exclusive finished journal.
        // The leaf consumes it on Continue/Err and leaves it live only on Break.
        match unsafe {
            Self::publish(
                ptr::from_mut(self),
                outbound,
                stream,
                ptr::from_mut(&mut *block),
            )
        }? {
            ControlFlow::Continue(()) => Ok(method),
            ControlFlow::Break(full) => {
                self.encoder.discard();
                // SAFETY: pressure left this original local block initialized.
                unsafe { ManuallyDrop::drop(&mut block) };
                Err(full.into())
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
