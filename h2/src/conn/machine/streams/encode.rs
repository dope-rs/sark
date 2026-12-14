use core::{borrow::BorrowMut, num::NonZero, ops::ControlFlow};
use o3::buffer::{
    bytes::window::reserve,
    storage::BuildError,
    write::{self, Commit, Sink as _},
};
use o3::depot::array::Len;
use sark_core::http::{
    field,
    payload::response::{Encoded, encoded::Prepared},
};
use sark_core::manifold::stream::Boundary;

use crate::{
    block::Initial,
    conn::{
        self,
        machine::streams::{Admission, Inline, Writer, writer},
        outputs::headers,
    },
    flow,
    frame::{self, layout, numbers},
    server::response::{CAPACITY, Pending},
    stream,
};

type Direct<'a, 'd, R, V> =
    Admission<Writer<'a, 'd, R>, Result<Writer<'a, 'd, R, true>, (Writer<'a, 'd, R>, V)>>;
pub(crate) fn write_body<const EXACT: bool>(
    value: impl Prepared,
    mut row: write::raw::Slice<'_, impl BorrowMut<usize>>,
) -> Result<usize, conn::Error> {
    if EXACT {
        return Encoded::<true>
            .write(value.into_parts().1, row)
            .map_err(conn::Error::Build);
    }
    value
        .write_to(&mut row)
        .map_err(BuildError::Build)
        .map_err(conn::Error::Build)?;
    Ok(row.len())
}

fn staged(
    data: reserve::Prefixed<'_, { frame::HEADER_LEN }>,
    key: crate::Key,
    amount: NonZero<u16>,
    boundary: Boundary,
) -> Result<Inline, conn::Error> {
    let [middle, low] = amount.get().to_be_bytes();
    let length = numbers::Length::from_wire(0, middle, low);
    let header = layout::Data::wire_header(key.id(), boundary, length);
    data.finish(header, usize::from(amount.get()))
        .map_err(conn::Error::HeaderWire)?;
    Ok(Inline { amount, boundary })
}

pub(super) fn inline(
    writer: &mut Writer<'_, '_, impl Initial>,
    fields: &impl field::Source,
    value: impl Prepared,
    (pending, limit): (&mut Pending<'_>, Len<CAPACITY>),
    length: NonZero<u16>,
) -> Result<(), conn::Error> {
    let (key, record) = writer.record.parts();
    let peer = writer.peer;
    let egress = &mut *writer.egress;
    let headers = &mut egress.headers;
    let effect = stream::Sending::new(record.state, Boundary::More);
    let extent = limit.get();
    let mut early = if effect.is_ok() {
        headers::inline(headers, &mut egress.outbound, fields, peer, key, extent)
    } else {
        None
    };
    let mut grant = None;
    let mut selected = None;
    if let Some(Ok(tail)) = &mut early
        && let Some(data) = tail.try_prefixed::<{ frame::HEADER_LEN }>(extent)
    {
        let pair = flow::Pair {
            conn: &mut writer.flow.send_window,
            stream: &mut record.send_window,
        };
        match pair.inline(length) {
            ControlFlow::Continue(amount) => selected = Some((amount, data)),
            ControlFlow::Break(block) => grant = Some(ControlFlow::Break(block)),
        }
    }
    if let Some((amount, mut data)) = selected {
        let sent = usize::from(amount.get());
        let result = write_body::<true>(value, data.body()).and_then(|written| {
            let boundary = if written == sent {
                Boundary::End
            } else {
                pending
                    .spill(limit)
                    .frame(|mut out| {
                        out.write_slice(&data.as_ref()[sent..])?;
                        Commit::commit(out);
                        Ok(())
                    })
                    .map_err(BuildError::Build)
                    .map_err(conn::Error::Build)?;
                Boundary::More
            };
            staged(data, key, amount, boundary)
        });
        match result {
            Ok(body) => grant = Some(ControlFlow::Continue(body)),
            Err(error) => {
                headers.abandon();
                return Err(error);
            }
        }
    } else if let Err(error) = pending.spill(limit).body::<true>(value) {
        if matches!(early, Some(Ok(_))) {
            headers.abandon();
        }
        return Err(error);
    }
    let effect = effect.map_err(|error| conn::Error::Transition(key.id(), error))?;
    let Some(early) = early else {
        return headers::prepare(headers, None, fields, peer, key, effect);
    };
    early?.defer();
    headers.defer(effect, grant);
    Ok(())
}

pub(crate) fn direct<
    'a,
    'd,
    const EXACT: bool,
    R: Initial,
    S: field::Source + Copy,
    V: Prepared,
>(
    mut writer: Writer<'a, 'd, R>,
    fields: S,
    limit: NonZero<u16>,
    value: V,
) -> Direct<'a, 'd, R, V> {
    match admit::<EXACT, _, _, _>(&mut writer, fields, limit, value) {
        Ok(None) => Ok(Ok(writer::phase(writer))),
        Ok(Some(value)) => Ok(Err((writer, value))),
        Err(error) => Err((writer, error)),
    }
}

fn admit<const EXACT: bool, R: Initial, S: field::Source + Copy, V: Prepared>(
    writer: &mut Writer<'_, '_, R>,
    fields: S,
    limit: NonZero<u16>,
    value: V,
) -> Result<Option<V>, conn::Error> {
    let (key, record) = writer.record.parts();
    let peer = writer.peer;
    let egress = &mut *writer.egress;
    let headers = &mut egress.headers;
    let extent = usize::from(limit.get());
    let pair = flow::Pair {
        conn: &mut writer.flow.send_window,
        stream: &mut record.send_window,
    };
    let ControlFlow::Continue(credit) = pair.inline(limit) else {
        return Ok(Some(value));
    };
    let Ok(effect) = stream::Sending::new(record.state, Boundary::More) else {
        return Ok(Some(value));
    };
    if credit != limit || extent > peer.max_frame_size.into_usize() {
        return Ok(Some(value));
    }
    let Some(grant) = headers::inline(headers, &mut egress.outbound, fields, peer, key, extent)
    else {
        return Ok(Some(value));
    };
    let mut tail = grant?;
    let Some(mut data) = tail.try_prefixed::<{ frame::HEADER_LEN }>(extent) else {
        headers.abandon();
        return Err(conn::Error::InactiveStream(key));
    };
    let written = match write_body::<EXACT>(value, data.body()) {
        Ok(written) => written,
        Err(error) => {
            headers.abandon();
            return Err(error);
        }
    };
    let length = if EXACT {
        credit
    } else if let Some(length) = NonZero::new(written as u16) {
        length
    } else {
        headers.abandon();
        let effect = stream::Sending::new(record.state, Boundary::End)
            .map_err(|error| conn::Error::Transition(key.id(), error))?;
        headers::prepare(
            headers,
            Some(&mut egress.outbound),
            fields,
            peer,
            key,
            effect,
        )?;
        return Ok(None);
    };
    let grant = match staged(data, key, length, Boundary::End) {
        Ok(body) => Some(ControlFlow::Continue(body)),
        Err(error) => {
            headers.abandon();
            return Err(error);
        }
    };
    tail.defer();
    headers.defer(effect, grant);
    Ok(None)
}
