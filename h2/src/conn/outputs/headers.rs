use core::{
    mem::ManuallyDrop,
    ops::ControlFlow,
    ptr::{self, NonNull},
};

use dynamic::{hash, mode, plan};
use o3::buffer::{pool, resident, segments, storage, write::consume};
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
    hpack::encode,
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
        if self.prepared.is_some() {
            return None;
        }
        Some(Idle {
            encoder: &mut self.encoder,
        })
    }

    pub(crate) fn is_idle(&self) -> bool {
        self.prepared.is_none()
    }

    pub(crate) fn capacity(&self) -> usize {
        self.encoder.capacity()
    }

    pub(crate) fn table_limit(&self) -> usize {
        self.encoder.max_size()
    }

    pub(crate) fn select(&mut self, key: stream::Key) -> Option<NonNull<Encoded>> {
        let encoded = self.prepared.as_mut()?;
        if encoded.stream() != key {
            return None;
        }
        Some(NonNull::from(encoded))
    }

    /// # Safety
    /// selected is this owner's unique live prepared field. No whole-owner
    /// reference may be created until this operation returns.
    pub(crate) unsafe fn discard_selected(owner: *mut Self, selected: NonNull<Encoded>) {
        unsafe { &mut *ptr::addr_of_mut!((*owner).encoder) }.discard();
        unsafe {
            ptr::drop_in_place(selected.as_ptr());
            ptr::addr_of_mut!((*owner).prepared).write(None);
        }
    }

    /// # Safety
    /// selected is this owner's unique live prepared field; outbound is disjoint.
    /// The selected loan ends here, including when pressure retains its value.
    pub(crate) unsafe fn commit_selected(
        owner: *mut Self,
        outbound: &mut outputs::Outbound<'_>,
        selected: NonNull<Encoded>,
    ) -> Result<ControlFlow<outputs::Full, stream::Sending>, conn::Error> {
        let stream = unsafe { selected.as_ref() }.stream();
        let block = unsafe { ptr::addr_of_mut!((*selected.as_ptr()).block) };
        match unsafe { Self::publish(owner, outbound, stream, block) } {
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

    pub(crate) fn pending(&self) -> Option<stream::Key> {
        self.prepared.as_ref().map(Encoded::stream)
    }

    pub(crate) fn discard(&mut self, key: stream::Key) -> bool {
        let owner = ptr::from_mut(self);
        // SAFETY: this exclusive owner has no outstanding selected loan.
        let Some(selected) = (unsafe { &mut *owner }).select(key) else {
            return false;
        };
        // SAFETY: select issued this owner's sole live field loan.
        unsafe { Self::discard_selected(owner, selected) };
        true
    }

    pub(crate) fn prepare<S: field::Source>(
        &mut self,
        source: S,
        peer: &config::Settings,
        target: stream::raw::Marked,
        effect: stream::Sending,
    ) -> Result<NonNull<Encoded>, conn::Error> {
        let wire = self.wire(peer, target)?;
        let Self {
            prepared,
            encoder,
            capacity,
            ..
        } = self;
        match prepared {
            vacant @ None => {
                let block = Self::block(encoder, capacity.list(), source, peer, wire, None)?;
                Ok(NonNull::from(vacant.insert(Encoded {
                    block,
                    target: target.key(),
                    effect,
                })))
            }
            Some(_) => Err(conn::Error::HeaderBusy),
        }
    }

    fn wire(
        &mut self,
        peer: &config::Settings,
        target: stream::raw::Marked,
    ) -> Result<wire::Wire, conn::Error> {
        let cap = self.blocks.slots();
        let used = cap - self.blocks.available();
        let span = match self.blocks.acquire() {
            Some(span) => span,
            None => return Err(conn::Error::HeaderEncodeFull { used, limit: cap }),
        };
        wire::Wire::new(span, peer.max_frame_size, target).map_err(conn::Error::HeaderWire)
    }

    fn block<S: field::Source>(
        encoder: &mut encode::Encoder,
        capacity: usize,
        source: S,
        peer: &config::Settings,
        mut wire: wire::Wire,
        method: Option<&mut response::Method>,
    ) -> Result<wire::Block, conn::Error> {
        let limit = peer
            .max_header_list_size
            .map_or(capacity, |limit| capacity.min(limit as usize));
        match encoder.prepare(
            source,
            &mut wire,
            limit,
            peer.enable_connect_protocol,
            method,
        ) {
            Ok(()) => Ok(wire.finish()),
            Err(encode::fields::Error::Write(error)) => {
                drop(wire);
                encoder.discard();
                Err(conn::Error::HeaderWire(error))
            }
            Err(error) => {
                encoder.discard();
                Err(conn::Error::HeaderEncode(error))
            }
        }
    }

    fn apply(encoder: &mut encode::Encoder) {
        // SAFETY: the same finished journal remains exclusive until publication.
        unsafe { dynamic::table::delta::raw::apply(encoder) };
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
        let positive = unsafe { &*block }.len();
        let wire_len = positive.get();
        // SAFETY: codec and pool metadata are disjoint from the selected block.
        let encoder = unsafe { &mut *ptr::addr_of_mut!((*owner).encoder) };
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
                            block.read().into_shared()
                        )));
                    slot.publish_wire(stream, mark, positive);
                }
                Self::apply(encoder);
                return Ok(ControlFlow::Continue(()));
            }
        } else {
            match outbound.try_append([unsafe { &*block }.as_ref()]) {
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
        let wire = self.wire(
            peer,
            stream::raw::Marked::new(stream, matches!(boundary, Boundary::End)),
        )?;
        let mut method = response::Method::Other;
        let block = match &self.prepared {
            None => Self::block(
                &mut self.encoder,
                self.capacity.list(),
                source,
                peer,
                wire,
                Some(&mut method),
            )?,
            Some(_) => return Err(conn::Error::HeaderBusy),
        };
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
