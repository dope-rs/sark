use core::task::Poll;

use o3::buffer::{resident, storage, write::consume::Consume as _};
use sark_core::life::session;
use sark_http::field::metadata::section::rules;

use crate::{
    block::Initial,
    conn::{
        self,
        ingress::{headers, input, input::Refill},
        machine::{decoder::settings, ops::state},
        outputs, registry,
        registry::history,
    },
    frame::{self, controls::Priority, layout, numbers, payload},
};

pub(super) fn progress<'d, R: Initial, F: rules::Policy, C>(
    input: &mut input::FrameInput<'d, C>,
    headers: &mut headers::Blocks<F, R>,
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'d>,
    source: &mut impl Iterator<Item = C>,
) -> Result<Poll<()>, conn::Error>
where
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
{
    if !input.is_ready() || headers.pending().is_some() {
        return Ok(Poll::Pending);
    }
    loop {
        let Some(header) = input.next_frame(state.local.max_frame_size)? else {
            match input.refill(source)? {
                Refill::Added => continue,
                Refill::Exhausted => return Ok(Poll::Ready(())),
            }
        };
        match header.kind {
            numbers::Type::Settings => {
                settings(input, headers, state, egress, header)?;
            }
            numbers::Type::Ping => {
                ping(input, egress, header)?;
            }
            numbers::Type::WindowUpdate => window(input, state, header)?,
            numbers::Type::Priority => priority(input, header)?,
            _ => return Ok(Poll::Pending),
        }
    }
}

pub(super) fn settings<'d, R: Initial, F: rules::Policy, C>(
    input: &mut input::FrameInput<'d, C>,
    headers: &mut headers::Blocks<F, R>,
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'d>,
    header: layout::Header,
) -> Result<frame::Ack, conn::Error>
where
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
{
    let ack = frame::Ack::from(header.flags);
    match ack {
        frame::Ack::Complete => {
            settings::acknowledge(headers, state, header)?;
            input
                .bytes
                .try_consume(frame::HEADER_LEN)
                .map_err(conn::Error::Consume)?;
        }
        frame::Ack::Required => {
            header.check_conn().map_err(conn::Error::ParseError)?;
            if !header.length.into_u32().is_multiple_of(6) {
                return Err(conn::Error::ParseError(numbers::ParseError::SettingsSize {
                    actual: header.length.into_usize(),
                    ack,
                }));
            }
            settings::apply(input, state, egress, header)?;
        }
    }
    Ok(ack)
}

pub(super) fn ping<'d, C>(
    input: &mut input::FrameInput<'d, C>,
    egress: &mut outputs::Egress<'d>,
    header: layout::Header,
) -> Result<payload::Ping, conn::Error>
where
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
{
    let mut bytes = [0; 8];
    input.copy_frame(header, &mut bytes)?;
    let ping = payload::Ping::parse(header, &bytes).map_err(conn::Error::ParseError)?;
    let wire;
    let reply = match ping.ack {
        frame::Ack::Required => {
            wire = payload::Ping {
                ack: frame::Ack::Complete,
                opaque: ping.opaque,
            }
            .wire_bytes();
            Some(egress.outbound.try_append([&wire])?)
        }
        frame::Ack::Complete => None,
    };
    input
        .bytes
        .try_consume(frame::HEADER_LEN + bytes.len())
        .map_err(conn::Error::Consume)?;
    if let Some(reply) = reply {
        reply.commit();
    }
    Ok(ping)
}

pub(super) fn window<'d, R: Initial, C>(
    input: &mut input::FrameInput<'d, C>,
    state: &mut state::State<R>,
    header: layout::Header,
) -> Result<(), conn::Error>
where
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
{
    let mut bytes = [0; 4];
    input.copy_frame(header, &mut bytes)?;
    let update = payload::WindowUpdate::parse(header, &bytes).map_err(conn::Error::ParseError)?;
    input
        .bytes
        .try_consume(frame::HEADER_LEN + bytes.len())
        .map_err(conn::Error::Consume)?;
    let Some(stream) = update.stream_id.nonzero() else {
        let blocked = state.flow.send_window.available() == 0;
        state
            .flow
            .send_window
            .increase(update.increment)
            .map_err(conn::Error::Increase)?;
        if blocked && state.flow.send_window.available() != 0 {
            state.flow.mark_open();
        }
        return Ok(());
    };
    match state
        .active_streams
        .add_send(&state.stream_history, stream, update.increment)?
    {
        registry::raw::Update::Applied | registry::raw::Update::Past(history::Past::Closed) => {
            Ok(())
        }
        registry::raw::Update::Past(history::Past::Idle) => {
            Err(conn::Error::Protocol(conn::Protocol::Idle(stream.get())))
        }
    }
}

pub(super) fn priority<'d, C>(
    input: &mut input::FrameInput<'d, C>,
    header: layout::Header,
) -> Result<(), conn::Error>
where
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
{
    let mut bytes = [0; 5];
    input.copy_frame(header, &mut bytes)?;
    Priority::read(header, &bytes).map_err(conn::Error::ParseError)?;
    input
        .bytes
        .try_consume(frame::HEADER_LEN + bytes.len())
        .map_err(conn::Error::Consume)
}
