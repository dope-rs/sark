use core::{borrow::BorrowMut, num::NonZero, ops::ControlFlow};
use o3::buffer::{
    bytes::window::reserve,
    storage::BuildError,
    write::{self, Sink as _},
};
use sark_core::http::{
    field,
    payload::response::{Encoded, encoded::Prepared},
};
use sark_core::manifold::stream::Boundary;

use crate::{
    block::Initial,
    conn::{
        self,
        machine::streams::{Admission, Inline, Writer},
        outputs::{headers, wire},
    },
    flow,
    frame::{self, layout, numbers},
    stream,
};

type ResultOf<'a, 'd, R> = Admission<Writer<'a, 'd, R>, Writer<'a, 'd, R, true>>;
type Direct<'a, 'd, R, V> =
    Admission<Writer<'a, 'd, R>, Result<Writer<'a, 'd, R, true>, (Writer<'a, 'd, R>, V)>>;
pub(crate) fn write<const EXACT: bool>(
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

pub(crate) fn inline<'a, 'd, R: Initial, S: field::Source>(
    mut writer: Writer<'a, 'd, R>,
    fields: S,
    value: impl Prepared,
    row: write::raw::Slice<'_, &mut usize>,
) -> ResultOf<'a, 'd, R> {
    match prepare(&mut writer, fields, value, row) {
        Ok(()) => Ok(writer.phase()),
        Err(error) => Err((writer, error)),
    }
}

fn prepare<R: Initial, S: field::Source>(
    writer: &mut Writer<'_, '_, R>,
    fields: S,
    value: impl Prepared,
    mut row: write::raw::Slice<'_, &mut usize>,
) -> Result<(), conn::Error> {
    let (key, record) = writer.record.parts();
    let peer = writer.peer;
    let egress = &mut *writer.egress;
    let headers = &mut egress.headers;
    let effect = stream::Sending::new(record.state, Boundary::More);
    let mut early = if effect.is_ok()
        && headers.can_encode()
        && let Some(mut tail) = headers::tail::<S>(headers, Some(&mut egress.outbound), peer, 0)
    {
        let frames = wire::Frames::new(peer.max_frame_size, key.id(), Boundary::More);
        Some(headers::inline(headers, &mut tail, &fields, peer, &frames, 0).map(|()| tail))
    } else {
        None
    };
    let extent = row.remaining();
    let mut selected = None;
    if let (Some(Ok(tail)), Some(length)) = (
        &mut early,
        u16::try_from(extent).ok().and_then(NonZero::new),
    ) && let Some(data) = tail.try_prefixed::<{ frame::HEADER_LEN }>(extent)
    {
        let pair = flow::Pair {
            conn: &mut writer.flow.send_window,
            stream: &mut record.send_window,
        };
        selected = Some(pair.inline(length).map_continue(|credit| (credit, data)));
    }
    let dest = match &mut selected {
        Some(ControlFlow::Continue((_, data))) => data.body(),
        _ => row.reborrow(),
    };
    let written = match write::<true>(value, dest) {
        Ok(written) => written,
        Err(error) => {
            if matches!(early, Some(Ok(_))) {
                headers.abandon();
            }
            return Err(error);
        }
    };
    let effect = effect.map_err(|error| conn::Error::Transition(key.id(), error))?;
    let grant = match selected {
        Some(ControlFlow::Continue((amount, data))) => {
            let sent = usize::from(amount.get());
            let boundary = if written == sent {
                Boundary::End
            } else {
                if let Err(error) = row.write_slice(&data.as_ref()[sent..]) {
                    headers.abandon();
                    return Err(conn::Error::Build(BuildError::Build(error)));
                }
                Boundary::More
            };
            match staged(data, key, amount, boundary) {
                Ok(body) => Some(ControlFlow::Continue(body)),
                Err(error) => {
                    headers.abandon();
                    return Err(error);
                }
            }
        }
        Some(ControlFlow::Break(block)) => Some(ControlFlow::Break(block)),
        None => None,
    };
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
        Ok(None) => Ok(Ok(writer.phase())),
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
    if credit != limit || !headers.can_encode() || extent > peer.max_frame_size.into_usize() {
        return Ok(Some(value));
    }
    let Some(mut tail) = headers::tail::<S>(headers, Some(&mut egress.outbound), peer, extent)
    else {
        return Ok(Some(value));
    };
    let frames = wire::Frames::new(peer.max_frame_size, key.id(), Boundary::More);
    headers::inline(headers, &mut tail, fields, peer, &frames, extent)?;
    let Some(mut data) = tail.try_prefixed::<{ frame::HEADER_LEN }>(extent) else {
        headers.abandon();
        return Err(conn::Error::InactiveStream(key));
    };
    let written = match write::<EXACT>(value, data.body()) {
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
