use crate::block::Initial;
use o3::buffer::{resident, segments::queue, storage, write::consume::Consume as _};
use sark_core::life::session;
use sark_http::field::metadata::section::rules;

use crate::{
    Endpoint,
    conn::{self, ingress::headers, ingress::input, machine::ops::state, outputs},
    frame::{self, layout, numbers},
    stream,
};

pub(super) fn apply<'d, R, C>(
    input: &mut input::FrameInput<'d, C>,
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'d>,
    header: layout::Header,
) -> Result<(), conn::Error>
where
    R: Initial,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
{
    let idle = egress.headers.idle().ok_or(conn::Error::HeaderBusy)?;
    let ack = layout::Header {
        length: numbers::Length::ZERO,
        kind: numbers::Type::Settings,
        flags: numbers::Flags(numbers::Flags::ACK),
        stream_id: stream::Id::CONNECTION,
    }
    .wire_bytes();
    let append = egress.outbound.try_append([&ack])?;
    let mut next = state.peer;
    let mut minimum: Option<u32> = None;
    let before = state.peer.initial_window_size as i64;
    let mut adjust = false;
    let mut cursor = input.bytes.cursor();
    let read = |cursor: &mut queue::Cursor<'_, C>, offset| -> Result<_, conn::Error> {
        let mut chunk = [0; 6];
        let start = frame::HEADER_LEN + offset;
        cursor.seek(start).map_err(conn::Error::Input)?;
        queue::Array::try_new(cursor, start)
            .map_err(conn::Error::Input)?
            .copy(&mut chunk);
        let id_raw = u16::from_be_bytes([chunk[0], chunk[1]]);
        let value = u32::from_be_bytes([chunk[2], chunk[3], chunk[4], chunk[5]]);
        Ok((numbers::SettingId::from_u16(id_raw), value))
    };
    let mut offset = 0;
    while offset < header.length.into_usize() {
        let (id, value) = read(&mut cursor, offset)?;
        if let Some(id) = id {
            match crate::Endpoint::of::<R>() {
                Endpoint::Client if id == numbers::SettingId::EnablePush && value != 0 => {
                    return Err(conn::Error::Setting { id, value });
                }
                Endpoint::Client | Endpoint::Server => {}
            }
            if id == numbers::SettingId::InitialWindowSize && value != next.initial_window_size {
                adjust = true;
            }
            next.apply(id, value)?;
            if id == numbers::SettingId::HeaderTableSize {
                minimum = Some(minimum.map_or(value, |minimum| minimum.min(value)));
            }
        }
        offset += 6;
    }
    if adjust && state.active_streams.store.active_len() != 0 {
        let mut previous = before;
        cursor = input.bytes.cursor();
        offset = 0;
        while offset < header.length.into_usize() {
            let (id, value) = read(&mut cursor, offset)?;
            if id == Some(numbers::SettingId::InitialWindowSize) {
                let value = i64::from(value);
                let delta = value - previous;
                if delta != 0 {
                    state
                        .active_streams
                        .adjust_send(delta as i32)
                        .map_err(conn::Error::Adjust)?;
                }
                previous = value;
            }
            offset += 6;
        }
    }
    state.peer = next;
    idle.apply(minimum, next.header_table_size);
    let total = frame::HEADER_LEN + header.length.into_usize();
    input
        .bytes
        .try_consume(total)
        .map_err(conn::Error::Consume)?;
    append.commit();
    Ok(())
}

pub(super) fn acknowledge<R: Initial, F: rules::Policy>(
    headers: &mut headers::Blocks<F, R>,
    state: &mut state::State<R>,
    header: layout::Header,
) -> Result<(), conn::Error> {
    header.check_conn().map_err(conn::Error::ParseError)?;
    if header.length != numbers::Length::ZERO {
        return Err(conn::Error::ParseError(numbers::ParseError::SettingsSize {
            actual: header.length.into_usize(),
            ack: frame::Ack::Complete,
        }));
    }
    headers.acknowledge(state.local.header_table_size as usize)?;
    state.lifecycle.mark_acked();
    Ok(())
}
