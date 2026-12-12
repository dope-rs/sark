use std::{convert::Infallible, mem::MaybeUninit, num::NonZero, ops::ControlFlow, ptr::NonNull};

use crate::block::{Initial, Plan};
use o3::buffer::segments;
use sark_core::{
    life::{self, owners},
    manifold::stream::Boundary,
};
use sark_http::{field, payload::response::encoded};

use crate::{
    conn::{
        self, event,
        machine::streams::{Egress, Writer, writer},
        outputs::{Full, headers, wire},
        registry,
    },
    flow,
    frame::{self, layout, numbers},
    stream,
};

pub(super) fn finish<'d, R>(writer: Writer<'_, 'd, R>)
where
    R: Initial,
{
    if writer::raw::record(&writer).state == stream::State::Closed {
        retire(writer);
    }
}

pub(super) fn retire<R: Initial>(writer: Writer<'_, '_, R>) {
    let streams = &mut writer.conn.state.active_streams;
    // SAFETY: the writer's original exclusive loan keeps this selected row active until removal.
    let row = unsafe { registry::raw::Transition::selected(&mut streams.store, writer.key) };
    row.remove(false);
}

pub(super) fn reset<'d, V: event::Evidence, R>(
    writer: Writer<'_, 'd, R>,
    error: numbers::ErrorCode,
) -> Option<V::Retired>
where
    R: Initial,
{
    let conn = writer.conn;
    let streams = &mut conn.state.active_streams;
    // SAFETY: consuming the writer ends all loans before changing this same active row.
    let row = unsafe { registry::raw::Transition::selected(&mut streams.store, writer.key) };
    row.reset(
        error,
        &mut streams.pending_reset,
        &mut streams.reset_count,
        false,
    );
    let mut retired = None;
    conn.state
        .retire_reset::<V>(&mut conn.egress, writer.key, &mut retired);
    retired
}

/// # Safety
/// The original row admits this unchanged preparation's limit.
pub(crate) unsafe fn inline<R: Initial, S: field::Source, const N: usize>(
    writer: &mut Writer<'_, '_, R>,
    fields: S,
    value: impl encoded::raw::Prepared,
    row: &mut [MaybeUninit<u8>; N],
) -> Result<usize, conn::Error> {
    // SAFETY: the caller already admitted this preparation into this original row.
    let row = unsafe { row.get_unchecked_mut(..value.limit()) };
    let key = writer.key;
    let (egress, window, peer, record) = writer::raw::parts(writer);
    let headers = &mut egress.headers;
    let effect = stream::Sending::new(record.state, Boundary::More);
    let frames = wire::Frames::new(peer.max_frame_size, key.id(), Boundary::More);
    let mut slot = if effect.is_ok() {
        headers::raw::tail::<S>(headers, Some(&mut egress.outbound), peer, 0)
    } else {
        None
    };
    let early = if headers.can_encode() {
        slot.as_deref_mut()
            .map(|bytes| headers::raw::inline(headers, bytes, &fields, peer, &frames))
    } else {
        None
    };
    let mut slot_for = None;
    if let (Some(Ok(head)), Some(bytes), Some(length)) = (
        &early,
        slot.as_deref_mut(),
        u16::try_from(row.len()).ok().and_then(NonZero::new),
    ) {
        let start = head.get() as usize + frame::HEADER_LEN;
        if let Some(data) = bytes.get_mut(start..start + row.len()) {
            slot_for = Some(
                (flow::Pair {
                    conn: window,
                    stream: &mut record.send_window,
                })
                .inline(length)
                .map_continue(|credit| (credit, data)),
            );
        }
    }
    let output = match &mut slot_for {
        Some(ControlFlow::Continue((_, data))) => &mut **data,
        _ => &mut *row,
    };
    // SAFETY: either destination was selected for the original admitted extent.
    let written = match unsafe { value.write_exact(output) } {
        Ok(written) => written,
        Err(error) => {
            if matches!(early, Some(Ok(_))) {
                headers.abandon();
            }
            return Err(conn::Error::Build(error));
        }
    };
    let effect = effect.map_err(|error| conn::Error::Transition(key.id(), error))?;
    let mut stored = written;
    let block = match early {
        Some(early) => {
            let head = early?;
            let grant = match slot_for {
                Some(ControlFlow::Continue((credit, bytes))) => {
                    let sent = usize::from(credit.amount().get());
                    stored = written - sent;
                    if stored != 0 {
                        row[..stored].copy_from_slice(&bytes[sent..]);
                    }
                    Some(ControlFlow::Continue(credit))
                }
                Some(ControlFlow::Break(block)) => Some(ControlFlow::Break(block)),
                None => None,
            };
            wire::Block::Tail(head, grant)
        }
        None => headers::raw::block(headers, slot, fields, peer, &frames)?,
    };
    headers.prepared(block, key, effect);
    Ok(stored)
}

/// # Safety
/// `inline` succeeded on this writer and its prepared output is unchanged.
pub(crate) unsafe fn direct<R: Initial, S: field::Source + Copy, V>(
    writer: &mut Writer<'_, '_, R>,
    fields: S,
    limit: NonZero<u16>,
    value: V,
    write: impl FnOnce(V, &mut [MaybeUninit<u8>]) -> Result<usize, conn::Error>,
) -> Result<Result<(), V>, conn::Error> {
    let key = writer.key;
    let (egress, window, peer, record) = writer::raw::parts(writer);
    let headers = &mut egress.headers;
    let extent = usize::from(limit.get());
    let pair = flow::Pair {
        conn: &mut *window,
        stream: &mut record.send_window,
    };
    let whole =
        matches!(pair.inline(limit), ControlFlow::Continue(credit) if credit.amount() == limit);
    let Ok(effect) = stream::Sending::new(record.state, Boundary::More) else {
        return Ok(Err(value));
    };
    if !whole || !headers.can_encode() || extent > peer.max_frame_size.into_usize() {
        return Ok(Err(value));
    }
    let Some(bytes) = headers::raw::tail::<S>(headers, Some(&mut egress.outbound), peer, extent)
    else {
        return Ok(Err(value));
    };
    let frames = wire::Frames::new(peer.max_frame_size, key.id(), Boundary::More);
    let (block, _) = bytes.split_at_mut(bytes.len() - extent);
    let head = headers::raw::inline(headers, block, fields, peer, &frames)?;
    let start = head.get() as usize + frame::HEADER_LEN;
    let Some(data) = bytes.get_mut(start..start + extent) else {
        headers.abandon();
        return Err(conn::Error::InactiveStream(key));
    };
    let written = match write(value, data) {
        Ok(written) => written,
        Err(error) => {
            headers.abandon();
            return Err(error);
        }
    };
    let Some(length) = u16::try_from(written).ok().and_then(NonZero::new) else {
        headers.abandon();
        let effect = stream::Sending::new(record.state, Boundary::End)
            .map_err(|error| conn::Error::Transition(key.id(), error))?;
        headers::raw::prepare(headers, Some(&mut egress.outbound), fields, peer, key, effect)?;
        return Ok(Ok(()));
    };
    let grant = flow::Pair {
        conn: window,
        stream: &mut record.send_window,
    }
    .inline(length);
    headers.prepared(wire::Block::Tail(head, Some(grant)), key, effect);
    Ok(Ok(()))
}

pub(crate) unsafe fn prepared<'a, 'd, R: Initial>(
    writer: Writer<'a, 'd, R>,
) -> Writer<'a, 'd, R, true> {
    writer.phase()
}

/// # Safety
/// The connection owns this grant from the preceding HEADERS admission. Its
/// unchanged private tail already contains the DATA payload after the header.
pub(crate) unsafe fn staged<'d, R>(
    writer: &mut Writer<'_, 'd, R>,
    credit: flow::Inline,
    boundary: Boundary,
    more: bool,
) -> conn::Sent
where
    R: Initial,
{
    let target = writer::raw::Target::from(writer);
    let amount = credit.amount().get();
    let [middle, low] = amount.to_be_bytes();
    let length = numbers::Length::from_wire(0, middle, low);
    let header = layout::Data::wire_header(target.key.id(), boundary, length);
    unsafe { target.output.bytes.publish(header, usize::from(amount)) };
    target.record.state = stream::Sending::advance(boundary, target.record.state);
    credit.commit(
        flow::Pair {
            conn: target.window,
            stream: &mut target.record.send_window,
        },
        more,
    )
}

pub(super) fn publish<const ABANDON: bool, R: Initial>(
    writer: &mut Writer<'_, '_, R, true>,
) -> Result<ControlFlow<Full, (stream::Sending, conn::InlineData)>, conn::Error> {
    let egress = &mut writer.conn.egress;
    // SAFETY: the writer owns the finished journal and its unchanged output tail.
    let result =
        unsafe { headers::raw::commit(&mut egress.headers, &mut egress.outbound, writer.key) }?;
    if ABANDON && let ControlFlow::Break(full) = result {
        egress.headers.abandon();
        return Err(full.into());
    }
    Ok(result)
}

/// # Safety
/// The selected body is the live child of this exclusively held duplex output.
pub(crate) unsafe fn duplex<'d, K: Copy, M: life::Mode<K, stream::Key>>(
    out: Egress<'_, 'd, Plan>,
    key: stream::Key,
    child: NonNull<segments::raw::Data<'d, (), Infallible>>,
    parent: NonNull<Option<segments::raw::Data<'d, (), Infallible>>>,
    boundary: Boundary,
    owner: &mut owners::Sink<'_, K, M>,
) -> Result<conn::Sent, conn::Error> {
    let mut writer = Writer::new(out, key)?;
    unsafe {
        writer::raw::send::<false, true, _, _>(
            (&mut writer).into(),
            child,
            parent.as_ptr().cast(),
            boundary,
            owner,
        )
    }
}

/// # Safety
/// This key owns its first prepared duplex response before any registry transition.
pub(crate) unsafe fn hold(out: Egress<'_, '_, Plan>, key: stream::Key) {
    unsafe { out.conn.state.active_streams.hold(key) };
}

/// # Safety
/// The same key's unique duplex input has just been consumed.
pub(crate) unsafe fn unhold(out: Egress<'_, '_, Plan>, key: stream::Key) {
    unsafe { out.conn.state.active_streams.unhold(key) };
}
