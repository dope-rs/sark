use std::{convert::Infallible, mem::MaybeUninit, num::NonZero, ops::ControlFlow, ptr::NonNull};

use crate::block::{Initial, Plan};
use o3::buffer::{segments, write};
use sark_core::{
    life::{self, owners},
    manifold::stream::Boundary,
};
use sark_http::{
    field,
    payload::response::{Encode, Encoded},
};

use crate::{
    conn::{
        self, event, machine,
        machine::streams::{Egress, Writer, writer},
        outputs::{Full, headers, wire},
        registry,
    },
    flow,
    frame::{self, layout, numbers},
    stream,
};

pub(super) fn finish<'d, R>(writer: Writer<'_, 'd, R>) -> Result<(), conn::Error>
where
    R: Initial,
{
    let streams = &mut writer.conn.state.active_streams;
    // SAFETY: the writer's original exclusive loan keeps this selected row active until removal.
    let row = unsafe {
        registry::raw::Transition::selected(&mut streams.store, &mut streams.send_wakes, writer.key)
    };
    if row.get().state == stream::State::Closed {
        row.remove(false)?;
    }
    Ok(())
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
    let row = unsafe {
        registry::raw::Transition::selected(&mut streams.store, &mut streams.send_wakes, writer.key)
    };
    row.reset(
        error,
        &mut streams.pending_reset,
        &mut streams.reset_count,
        false,
    );
    conn.state.retire_reset::<V>(&mut conn.egress, writer.key)
}

type Publication<W> = (W, Result<ControlFlow<Full, conn::InlineData>, conn::Error>);

fn encode<R: Initial, S: field::Source>(
    core: &mut machine::Protocol<'_, R>,
    key: stream::Key,
    state: stream::State,
    fields: S,
    value: impl Encode,
    row: &mut [MaybeUninit<u8>],
) -> Result<usize, conn::Error> {
    let peer = &core.state.peer;
    let headers = &mut core.egress.headers;
    let effect = stream::Sending::new(state, Boundary::More);
    let frames = wire::Frames::new(peer.max_frame_size, key.id(), Boundary::More);
    let mut slot = if effect.is_ok() {
        headers.tail::<S>(Some(&mut core.egress.outbound), peer)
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
        u8::try_from(row.len()).ok().and_then(NonZero::new),
    ) {
        let start = head.get() as usize + frame::HEADER_LEN;
        if let Some(data) = bytes.get_mut(start..start + row.len()) {
            let active = &mut core.state.active_streams;
            // SAFETY: the writer owns the same live key until this publication.
            let record = unsafe {
                registry::raw::Transition::selected(&mut active.store, &mut active.send_wakes, key)
            }
            .into_active();
            slot_for = Some(
                (flow::Pair {
                    conn: &mut core.state.flow.send_window,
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
    let written = match Encoded::<true>.write(value, write::raw::Slice::uninit(output)) {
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

pub(crate) fn inline<'a, 'd, R: Initial>(
    writer: Writer<'a, 'd, R>,
    state: stream::State,
    fields: impl field::Source,
    body: impl Encode,
    row: &mut [MaybeUninit<u8>],
) -> Result<(Writer<'a, 'd, R, true>, usize), (Writer<'a, 'd, R>, conn::Error)> {
    match encode(writer.conn, writer.key, state, fields, body, row) {
        Ok(count) => Ok((
            Writer {
                conn: writer.conn,
                key: writer.key,
            },
            count,
        )),
        Err(error) => Err((writer, error)),
    }
}

/// # Safety
/// The connection owns this grant from the preceding HEADERS admission. Its
/// unchanged private tail already contains the DATA payload after the header.
pub(crate) unsafe fn staged<'d, R>(
    writer: &mut Writer<'_, 'd, R>,
    credit: flow::Inline,
    boundary: Boundary,
) -> usize
where
    R: Initial,
{
    let target = writer::raw::Target::from(writer);
    let amount = credit.amount().get();
    let length = numbers::Length::from_wire(0, 0, amount);
    let header = layout::Data::wire_header(target.key.id(), boundary, length);
    unsafe { target.output.bytes.publish(header, usize::from(amount)) };
    credit.commit(flow::Pair {
        conn: target.window,
        stream: &mut target.record.send_window,
    });
    target.record.state = stream::Sending::advance(boundary, target.record.state);
    usize::from(amount)
}

pub(crate) fn publish<'a, 'd, const DATA: bool, R>(
    ready: Writer<'a, 'd, R, true>,
) -> Publication<Writer<'a, 'd, R>>
where
    R: Initial,
{
    let egress = &mut ready.conn.egress;
    // SAFETY: this writer owns the same finished journal and private output tail.
    let result = unsafe {
        headers::raw::commit::<DATA>(&mut egress.headers, &mut egress.outbound, ready.key)
    };
    let mut writer = Writer {
        conn: ready.conn,
        key: ready.key,
    };
    let step = result.map(|flow| {
        flow.map_continue(|(send, body)| {
            let state = &mut writer::raw::Target::from(&mut writer).record.state;
            *state = send.apply(*state);
            body
        })
    });
    (writer, step)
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
) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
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
