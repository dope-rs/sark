use std::mem::MaybeUninit;

use o3::buffer::{self, resident, segments::queue, storage};
use sark_core::life::session;
use sark_http::field::metadata::section::rules;

use crate::{
    Endpoint,
    block::Initial,
    conn::{self, ingress::headers, ingress::input, machine::ops::state, outputs},
    frame::{self, controls::Settings, layout, numbers, numbers::SettingId},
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
    let total = frame::HEADER_LEN + header.length.into_usize();
    let mut first = None;
    let mut middle = None;
    let cursor = |offset| {
        buffer::raw::Chunks::cursor(&input.bytes, offset).ok_or_else(|| {
            conn::Error::Input(queue::Bounds {
                offset,
                amount: 0,
                floor: 0,
                ceiling: input.bytes.len(),
            })
        })
    };
    let read = |fields: &mut queue::Iter<'_, C>| {
        fields
            .try_read(&mut MaybeUninit::uninit())
            .map(Settings::parameter)
            .map_err(conn::Error::Input)
    };
    let mut end = frame::HEADER_LEN;
    let mut fields = cursor(end)?;
    while end < total {
        end += 6;
        let (Some(id), value) = read(&mut fields)? else {
            continue;
        };
        match id {
            SettingId::EnablePush if Endpoint::of::<R>() == Endpoint::Client && value != 0 => {
                return Err(conn::Error::Setting { id, value });
            }
            SettingId::InitialWindowSize if value == next.initial_window_size => continue,
            SettingId::InitialWindowSize => {
                if first.is_none() {
                    first = Some(value);
                } else {
                    let offset = end - 6;
                    middle.get_or_insert(offset..offset).end = offset;
                }
            }
            SettingId::HeaderTableSize => {
                minimum = Some(minimum.map_or(value, |minimum| minimum.min(value)));
            }
            _ => {}
        }
        next.apply(id, value)?;
    }
    if let Some(mut previous) = first
        && state.active_streams.store.active_len() != 0
    {
        let mut adjust = |from: u32, to: u32| {
            state
                .active_streams
                .adjust_send(to as i32 - from as i32)
                .map_err(conn::Error::Adjust)
        };
        adjust(state.peer.initial_window_size, previous)?;
        if let Some(mut middle) = middle {
            fields = cursor(middle.start)?;
            while middle.start < middle.end {
                middle.start += 6;
                if let (Some(SettingId::InitialWindowSize), value) = read(&mut fields)?
                    && value != previous
                {
                    adjust(previous, value)?;
                    previous = value;
                }
            }
            adjust(previous, next.initial_window_size)?;
        }
    }
    state.peer = next;
    idle.apply(minimum, next.header_table_size);
    input.consume(total)?;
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
