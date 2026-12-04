use core::{num::NonZero, ops::ControlFlow};
use o3::buffer::{
    self, hold, resident, segments,
    storage::{self, Shared},
};
use sark_core::manifold::stream::Boundary;

use crate::{
    conn::{
        self,
        machine::{ops::state, streams},
        outputs::{self, modes, payloads},
        registry,
    },
    flow,
    frame::{self, layout},
    stream,
};

/// # Safety
/// The uninterrupted writer owns `key`'s active row and both original connection fields.
pub(super) unsafe fn parts(
    state: &mut state::State<impl crate::Role>,
    output: &mut outputs::Outbound<'_>,
    key: stream::Key,
    parts: layout::Parts<'_>,
    boundary: Boundary,
    max: streams::Limit,
) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
    let len = parts.first.len() + parts.second.len();
    let state::State {
        peer,
        flow,
        active_streams: active,
        ..
    } = state;
    // SAFETY: this is the unchanged row admitted by this exclusive writer.
    let mut row = unsafe {
        registry::raw::Transition::selected(&mut active.store, &mut active.send_wakes, key)
    };
    let record = row.active();
    let Some(room) = output
        .room::<modes::Buffered>()
        .and_then(|room| room.checked_sub(frame::HEADER_LEN))
    else {
        return Ok(ControlFlow::Break(conn::DataBlock::Egress));
    };
    if len != 0 && room == 0 {
        return Ok(ControlFlow::Break(conn::DataBlock::Egress));
    }
    if len != 0 && flow.send_window.available() == 0 {
        return Ok(ControlFlow::Break(conn::DataBlock::ConnectionFlow));
    }
    if len != 0 && record.send_window.available() == 0 {
        return Ok(ControlFlow::Break(conn::DataBlock::StreamFlow));
    }
    let debit = flow::Pair {
        conn: &mut flow.send_window,
        stream: &mut record.send_window,
    }
    .debit_up_to(key, peer.max_frame_size.take(len.min(room).min(max.get())));
    let length = debit.length();
    let written = length.into_usize();
    let boundary = if written == len {
        boundary
    } else {
        Boundary::More
    };
    let next = record
        .state
        .send(stream::Event::Data { boundary })
        .map_err(|error| conn::Error::Transition(key.id(), error))?;
    // SAFETY: debit bounded written by the same two unchanged slices.
    let (first, second) = unsafe { streams::raw::parts(parts, written) };
    let header = layout::Data::wire_header(key.id(), boundary, length);
    output.try_append([&header, first, second])?.commit();
    debit.commit();
    record.state = next;
    Ok(ControlFlow::Continue(written))
}

/// # Safety
/// The writer admitted this exact active key and retains the matching state and output.
pub(super) unsafe fn prefixed<'d>(
    state: &mut state::State<impl crate::Role>,
    output: &mut outputs::Outbound<'d>,
    key: stream::Key,
    prefix: &[u8],
    body: buffer::raw::Input<&mut Shared, (usize, usize)>,
    boundary: Boundary,
) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
    let total = prefix.len() + body.as_parts().1.1;
    let max = if prefix.len() > payloads::INLINE_PREFIX {
        streams::Limit(NonZero::<usize>::MIN.saturating_add(payloads::INLINE_PREFIX - 1))
    } else {
        streams::Limit::QUANTUM
    };
    let state::State {
        peer,
        flow,
        active_streams: active,
        ..
    } = state;
    // SAFETY: the writer retains the original admitted row.
    let mut row = unsafe {
        registry::raw::Transition::selected(&mut active.store, &mut active.send_wakes, key)
    };
    let record = row.active();
    let Some(room) = output
        .room::<modes::Retained>()
        .and_then(|room| room.checked_sub(frame::HEADER_LEN))
    else {
        return Ok(ControlFlow::Break(conn::DataBlock::Egress));
    };
    if total != 0 && room == 0 {
        return Ok(ControlFlow::Break(conn::DataBlock::Egress));
    }
    if total != 0 && flow.send_window.available() == 0 {
        return Ok(ControlFlow::Break(conn::DataBlock::ConnectionFlow));
    }
    if total != 0 && record.send_window.available() == 0 {
        return Ok(ControlFlow::Break(conn::DataBlock::StreamFlow));
    }
    let debit = flow::Pair {
        conn: &mut flow.send_window,
        stream: &mut record.send_window,
    }
    .debit_up_to(
        key,
        peer.max_frame_size.take(total.min(room).min(max.get())),
    );
    let length = debit.length();
    let written = length.into_usize();
    let boundary = if written == total {
        boundary
    } else {
        Boundary::More
    };
    let next = record
        .state
        .send(stream::Event::Data { boundary })
        .map_err(|error| conn::Error::Transition(key.id(), error))?;
    let head = written.min(prefix.len());
    let used = written - head;
    let resident =
        hold::Charge::from_owner(used, buffer::Residency::resident(&body)).resident_bytes;
    output
        .payloads
        .check_charge(resident)
        .map_err(conn::Error::RetainedCharge)?;
    let mark = output.head.after(output.bytes.len());
    let mut slot = output
        .payloads
        .try_reserve(u64::from(key.id().into_u32()))
        .map_err(conn::Error::Egress)?;
    let header = layout::Data::wire_header(key.id(), boundary, length);
    let inline = payloads::Inline::prefix(prefix, head);
    match body.try_prefix(used).map_err(conn::Error::Retain)? {
        Some(body) => {
            let body_len = body.len();
            unsafe { slot.body() }.write(segments::raw::Data::from(storage::NonEmpty::<
                Shared<resident::State<'d>>,
            >::from(body)));
            let credit = debit.reserve();
            record.state = next;
            unsafe { slot.publish_data(mark, header, inline, credit, body_len, resident) };
        }
        None => {
            let credit = debit.reserve();
            record.state = next;
            unsafe { slot.publish_prefix(mark, header, inline, credit) };
        }
    }
    Ok(ControlFlow::Continue(written))
}
