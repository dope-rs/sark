use core::{mem::ManuallyDrop, num::NonZero, ops::ControlFlow, ptr};
use dynamic::table::delta;
use o3::buffer::{
    pool, resident, segments, storage,
    write::{self, Sink as _, consume},
};
use sark_core::manifold::stream::Boundary;
use sark_http::{
    field,
    payload::{compress::dynamic, response},
};

use crate::conn::outputs::headers::{Encoded, Encoder};
use crate::{
    conn::{
        self, config,
        outputs::{self, modes, wire},
    },
    frame::{self, numbers},
    hpack::encode,
    stream,
};

pub(in crate::conn) fn prepare<S: field::Source>(
    headers: &mut Encoder,
    outbound: Option<&mut outputs::Outbound<'_>>,
    source: S,
    peer: &config::Settings,
    target: stream::Key,
    effect: stream::Sending,
) -> Result<(), conn::Error> {
    if !headers.is_idle() {
        let _span = headers.span()?;
        return Err(conn::Error::HeaderBusy);
    }
    let frames = wire::Frames::new(peer.max_frame_size, target.id(), effect.boundary());
    let block = if let Some((bytes, cutoff)) = headers.tail::<S>(outbound, peer) {
        // SAFETY: the full physical codec capacity was admitted and includes this header.
        let (first, rest) = unsafe { bytes.split_at_mut_unchecked(frame::HEADER_LEN) };
        first.write_copy_of_slice(&frames.first);
        let mut count = frame::HEADER_LEN as u32;
        // SAFETY: the exact same exclusive tail is bounded by the pool's u32 capacity.
        let spare = unsafe { write::raw::Spare::from_parts(rest, &mut count) };
        let last = headers.block(source, peer, frames.wire(spare), None)?;
        // SAFETY: this count includes the first nine initialized frame bytes.
        let extent = unsafe { NonZero::new_unchecked(count) };
        let len = count as usize;
        // SAFETY: the first header and committed HPACK sink initialized this exact prefix.
        let bytes = unsafe { bytes.get_unchecked_mut(..len).assume_init_mut() };
        if len < cutoff {
            unsafe { finish(&frames, bytes, last) };
            wire::Block::Tail(extent)
        } else {
            let mut held =
                storage::NonEmpty::<pool::Span>::try_append(headers.span()?, &frames.first)
                    .map_err(conn::Error::HeaderWire)?;
            let mut spare = write::raw::Spare::from(&mut held);
            spare
                .write_slice(&bytes[frame::HEADER_LEN..])
                .map_err(conn::Error::HeaderWire)?;
            write::Commit::commit(spare);
            unsafe { finish(&frames, &mut held, last) };
            wire::Block::Held(held)
        }
    } else {
        let span = headers.span()?;
        held(headers, span, source, peer, frames, None)?
    };
    headers.prepared = Some(Encoded {
        block,
        target,
        effect,
    });
    Ok(())
}

fn held<S: field::Source>(
    headers: &mut Encoder,
    span: pool::Span,
    source: S,
    peer: &config::Settings,
    frames: wire::Frames,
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
    unsafe { finish(&frames, &mut bytes, last) };
    Ok(wire::Block::Held(bytes))
}

/// # Safety
/// The committed wire contains a frame header directly before its `used` trailing bytes.
unsafe fn finish(frames: &wire::Frames, bytes: &mut [u8], used: usize) {
    let end = bytes.len() - used;
    // SAFETY: the caller committed the final frame on this same exclusive output.
    let last = unsafe { bytes.get_unchecked_mut(end - frame::HEADER_LEN..end) };
    last[..3].copy_from_slice(&frames.max.take(used).wire_bytes());
    last[4] |= numbers::Flags::END_HEADERS;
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
    encoder: &mut encode::Encoder,
    blocks: &pool::Pool,
    outbound: &mut outputs::Outbound<'_>,
    stream: stream::Key,
    block: *mut wire::Block,
) -> Result<ControlFlow<outputs::Full>, conn::Error> {
    let held = match unsafe { &mut *block } {
        wire::Block::Tail(len) => {
            // SAFETY: only the uninterrupted exclusive writer may select a Tail.
            // Preparation initialized this admitted suffix of the same unchanged ring.
            unsafe { outbound.bytes.publish(len.get() as usize) };
            apply(encoder);
            return Ok(ControlFlow::Continue(()));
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
            apply(encoder);
            return Ok(ControlFlow::Continue(()));
        }
    } else {
        match outbound.try_append([unsafe { &*held }.as_ref()]) {
            Ok(output) => {
                output.commit();
                apply(encoder);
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

/// # Safety
/// This writer selected this initialized block under the same exclusive connection loan.
/// An unpublished ring tail must remain intact until this call.
pub(in crate::conn) unsafe fn commit(
    headers: &mut Encoder,
    outbound: &mut outputs::Outbound<'_>,
    key: stream::Key,
) -> Result<ControlFlow<outputs::Full, stream::Sending>, conn::Error> {
    let slot = ptr::from_mut(&mut headers.prepared);
    let selected = unsafe { (&mut *slot).as_mut_slice().as_mut_ptr() };
    let block = unsafe { &raw mut (*selected).block };
    match unsafe {
        publish(
            &mut headers.encoder,
            &headers.blocks,
            outbound,
            key,
            block,
        )
    } {
        Ok(ControlFlow::Break(full)) => Ok(ControlFlow::Break(full)),
        Ok(ControlFlow::Continue(())) => {
            let effect = unsafe { (&raw const (*selected).effect).read() };
            unsafe { slot.write(None) };
            Ok(ControlFlow::Continue(effect))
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
    let block = held(headers, span, source, peer, frames, Some(&mut method))?;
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
        ControlFlow::Continue(()) => Ok(method),
        ControlFlow::Break(full) => {
            headers.encoder.discard();
            // SAFETY: pressure left this original local block initialized.
            unsafe { ManuallyDrop::drop(&mut block) };
            Err(full.into())
        }
    }
}
