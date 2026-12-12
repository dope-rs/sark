use core::{
    mem::{ManuallyDrop, MaybeUninit},
    num::NonZero,
    ops::ControlFlow,
    ptr,
};
use o3::buffer::{
    pool, resident, segments, storage,
    write::{self, Sink as _, consume},
};
use sark_core::manifold::stream::Boundary;
use sark_http::{
    field,
    payload::{compress::dynamic::table::delta, response},
};

use crate::conn::outputs::headers::Encoder;
use crate::{
    conn::{
        self, config,
        outputs::{self, limits, modes, wire},
    },
    frame::{
        self,
        numbers::{self, Limit},
    },
    hpack::encode,
    stream,
};

pub(in crate::conn) fn tail<'a, S: field::Source>(
    headers: &Encoder,
    outbound: Option<&'a mut outputs::Outbound<'_>>,
    peer: &config::Settings,
    body: usize,
) -> Option<&'a mut [MaybeUninit<u8>]> {
    let out = outbound?;
    let upper = S::SECTION_SIZE?.checked_add(limits::Capacity::BLOCK_SLACK)?;
    let capacity = headers.blocks.capacity().get() as usize;
    if (upper > Limit::DEFAULT.into_usize() && upper > peer.max_frame_size.into_usize())
        || capacity <= 2 * (upper + frame::HEADER_LEN)
    {
        return None;
    }
    let block = if body == 0 {
        capacity
    } else {
        2 * (upper + frame::HEADER_LEN)
    };
    if out.room::<modes::Buffered>()? < block + body {
        return None;
    }
    // SAFETY: room excludes both reservations, live ring bytes and retained payloads.
    unsafe { out.bytes.tail(block + body) }
}

pub(in crate::conn) fn prepare<S: field::Source>(
    headers: &mut Encoder,
    outbound: Option<&mut outputs::Outbound<'_>>,
    source: S,
    peer: &config::Settings,
    target: stream::Key,
    effect: stream::Sending,
) -> Result<(), conn::Error> {
    let frames = wire::Frames::new(peer.max_frame_size, target.id(), effect.boundary());

    let bytes = tail::<S>(headers, outbound, peer, 0);
    let block = block(headers, bytes, source, peer, &frames)?;
    headers.prepared(block, target, effect);
    Ok(())
}

pub(in crate::conn) fn inline<S: field::Source>(
    headers: &mut Encoder,
    bytes: &mut [MaybeUninit<u8>],
    source: S,
    peer: &config::Settings,
    frames: &wire::Frames,
) -> Result<NonZero<u32>, conn::Error> {
    // SAFETY: this original tail includes the full admitted codec capacity.
    let (first, rest) = unsafe { bytes.split_at_mut_unchecked(frame::HEADER_LEN) };
    first.write_copy_of_slice(&frames.first);
    let mut count = frame::HEADER_LEN as u32;
    let spare = write::raw::Spare::from_parts(rest, &mut count);
    let last = headers.block(source, peer, frames.wire(spare), None)?;
    // SAFETY: the first header and the committed sink initialized the prefix.
    unsafe {
        finish(bytes.get_unchecked_mut(..count as usize).assume_init_mut(), last);
        Ok(NonZero::new_unchecked(count))
    }
}

pub(in crate::conn) fn block<S: field::Source>(
    headers: &mut Encoder,
    bytes: Option<&mut [MaybeUninit<u8>]>,
    source: S,
    peer: &config::Settings,
    frames: &wire::Frames,
) -> Result<wire::Block, conn::Error> {
    let Some(bytes) = bytes.filter(|_slot| headers.can_encode()) else {
        let span = headers.span()?;
        return held(headers, span, source, peer, frames, None);
    };
    let extent = inline(headers, bytes, source, peer, frames)?;
    let len = extent.get() as usize;
    if len < bytes.len().div_ceil(2) {
        return Ok(wire::Block::Tail(extent, None));
    }
    // SAFETY: the committed prefix starts with a complete first header.
    let wire = unsafe { bytes.get_unchecked(..len).assume_init_ref() };
    let (first, rest) = unsafe {
        (
            &*wire.as_ptr().cast::<[u8; frame::HEADER_LEN]>(),
            wire.get_unchecked(frame::HEADER_LEN..),
        )
    };
    let mut held = storage::NonEmpty::<pool::Span>::try_append(headers.span()?, first)
        .map_err(conn::Error::HeaderWire)?;
    let mut spare = write::raw::Spare::from(&mut held);
    spare.write_slice(rest).map_err(conn::Error::HeaderWire)?;
    write::Commit::commit(spare);
    Ok(wire::Block::Held(held))
}

fn held<S: field::Source>(
    headers: &mut Encoder,
    span: pool::Span,
    source: S,
    peer: &config::Settings,
    frames: &wire::Frames,
    method: Option<&mut response::Method>,
) -> Result<wire::Block, conn::Error> {
    let mut bytes = storage::NonEmpty::<pool::Span>::try_append(span, &frames.first)
        .map_err(conn::Error::HeaderWire)?;
    let last = headers.block(
        source,
        peer,
        frames.wire(write::raw::Spare::from(&mut bytes)),
        method,
    )?;
    unsafe { finish(&mut bytes, last) };
    Ok(wire::Block::Held(bytes))
}

/// # Safety
/// `used` is the final frame length returned by the same committed wire.
unsafe fn finish(bytes: &mut [u8], used: u32) {
    let end = bytes.len() - used as usize;
    // SAFETY: the caller committed the final frame on this same exclusive output.
    let last = unsafe { bytes.get_unchecked_mut(end - frame::HEADER_LEN..end) };
    // SAFETY: the wire bounded the final frame by its 24-bit limit.
    let length = unsafe { numbers::Length::from_proven(used) };
    last[..3].copy_from_slice(&length.wire_bytes());
    last[4] |= numbers::Flags::END_HEADERS;
}

fn apply(encoder: &mut encode::Encoder) {
    let (table, pending) = encoder.journal();
    // SAFETY: publication retains the same unapplied journal and table.
    unsafe { delta::raw::Commit::resume(table, pending) }.apply();
    encoder.finish_block();
}

/// # Safety
/// block is initialized, exclusively held, and belongs to owner's finished
/// journal. Continue and Err consume it; Break leaves it initialized.
unsafe fn publish(
    encoder: &mut encode::Encoder,
    blocks: &pool::Pool,
    outbound: &mut outputs::Outbound<'_>,
    stream: stream::Key,
    block: *mut wire::Block,
) -> Result<ControlFlow<outputs::Full, conn::InlineData>, conn::Error> {
    let held = match unsafe { &mut *block } {
        wire::Block::Tail(len, body) => {
            // SAFETY: only the uninterrupted exclusive writer may select a Tail.
            // Preparation initialized this admitted suffix of the same unchanged ring.
            unsafe { outbound.bytes.publish([], len.get() as usize) };
            apply(encoder);
            return Ok(ControlFlow::Continue(body.take()));
        }
        wire::Block::Held(held) => ptr::from_mut(held),
    };
    let positive = unsafe { &*held }.len();
    let wire_len = positive.get();
    let full = if wire_len >= blocks.capacity().get().div_ceil(2) as usize {
        if !outbound
            .room::<modes::Retained>()
            .is_some_and(|room| wire_len <= room)
        {
            outbound.full::<modes::Retained>(wire_len)
        } else {
            let mark = outbound.head.after(outbound.bytes.len());
            let slot = match outbound.payloads.try_reserve(u64::MAX) {
                Ok(slot) => slot,
                Err(error) => {
                    encoder.discard();
                    unsafe { ptr::drop_in_place(block) };
                    return Err(conn::Error::Egress(error));
                }
            };
            let held = storage::NonEmpty::<storage::Shared>::from(unsafe { held.read() });
            let body = storage::NonEmpty::<storage::Shared<resident::State<'_>>>::from(held);
            slot.wire(stream, mark, positive, segments::raw::Data::from(body));
            apply(encoder);
            return Ok(ControlFlow::Continue(None));
        }
    } else {
        match outbound.try_append([unsafe { &*held }.as_ref()]) {
            Ok(output) => {
                output.commit();
                apply(encoder);
                unsafe { ptr::drop_in_place(block) };
                return Ok(ControlFlow::Continue(None));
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

/// # Safety
/// This writer selected this initialized block under the same exclusive connection loan.
/// An unpublished ring tail must remain intact until this call.
pub(in crate::conn) unsafe fn commit(
    headers: &mut Encoder,
    outbound: &mut outputs::Outbound<'_>,
    key: stream::Key,
) -> Result<ControlFlow<outputs::Full, (stream::Sending, conn::InlineData)>, conn::Error> {
    let slot = ptr::from_mut(&mut headers.prepared);
    let selected = unsafe { (&mut *slot).as_mut_slice().as_mut_ptr() };
    let block = unsafe { &raw mut (*selected).block };
    match unsafe { publish(&mut headers.encoder, &headers.blocks, outbound, key, block) } {
        Ok(ControlFlow::Break(full)) => Ok(ControlFlow::Break(full)),
        Ok(ControlFlow::Continue(body)) => {
            let effect = unsafe { (&raw const (*selected).effect).read() };
            unsafe { slot.write(None) };
            Ok(ControlFlow::Continue((effect, body)))
        }
        Err(error) => {
            unsafe {
                ptr::drop_in_place(&raw mut (*selected).effect);
                slot.write(None);
            }
            Err(error)
        }
    }
}

pub(in crate::conn) fn encode<S: field::Source>(
    headers: &mut Encoder,
    outbound: &mut outputs::Outbound<'_>,
    stream: stream::Key,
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
    let block = held(headers, span, source, peer, &frames, Some(&mut method))?;
    let mut block = ManuallyDrop::new(block);
    // SAFETY: this local block came from the same exclusive finished journal.
    // The leaf consumes it on Continue/Err and leaves it live only on Break.
    match unsafe {
        publish(
            &mut headers.encoder,
            &headers.blocks,
            outbound,
            stream,
            ptr::from_mut(&mut *block),
        )
    }? {
        ControlFlow::Continue(_) => Ok(method),
        ControlFlow::Break(full) => {
            headers.encoder.discard();
            // SAFETY: pressure left this original local block initialized.
            unsafe { ManuallyDrop::drop(&mut block) };
            Err(full.into())
        }
    }
}
