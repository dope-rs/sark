use core::ops::ControlFlow;
use o3::mem;

use o3::buffer::{resident, storage, write::consume::Consume as _};
use sark_core::{life::session, manifold::stream::Boundary};
use sark_http::field::metadata::{
    block,
    section::{rules, state::Selected},
};

use crate::{
    Endpoint, conn,
    conn::{
        config, event,
        ingress::{
            header, headers, input,
            input::{Refill, Source as _},
        },
        machine::ops::state,
        outputs, registry,
        registry::history,
    },
    frame::{self, controls, layout, numbers, payload},
    stream,
};

use crate::conn::machine::decoder::{admit, chain, fresh, settings};

pub(super) fn step<'a, 'd, R, F, C, A, E>(
    input: &mut input::FrameInput<'d, C>,
    headers: &mut headers::Blocks<F, R>,
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'d>,
    mut event: mem::raw::Vacant<'a, event::Event<'d, R, Selected<F>, F::Block, E>>,
    source: &mut impl Iterator<Item = C>,
) -> Result<
    ControlFlow<mem::raw::Vacant<'a, event::Event<'d, R, Selected<F>, F::Block, E>>>,
    conn::Error,
>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    loop {
        use conn::ingress::input::Preface;
        let max = state.local.max_frame_size;
        let preface = input.poll_preface(max)?;
        let header = match preface {
            Preface::Established => break,
            Preface::Progress => {
                event.insert(event::Event::PrefaceComplete);
                return Ok(ControlFlow::Continue(()));
            }
            Preface::Missing => match input.refill(source)? {
                Refill::Added => continue,
                Refill::Exhausted => return Ok(ControlFlow::Break(event)),
            },
            Preface::Settings(header) => header,
        };
        let ack = frame::Ack::from(header.flags);
        if header.kind != numbers::Type::Settings
            || ack == frame::Ack::Complete
            || !header.stream_id.is_zero()
        {
            return Err(conn::Error::InitialSettings {
                kind: header.kind as u8,
                ack,
                stream: header.stream_id,
            });
        }
        if !header.length.into_u32().is_multiple_of(6) {
            return Err(conn::Error::ParseError(numbers::ParseError::SettingsSize {
                actual: header.length.into_usize(),
                ack: frame::Ack::Required,
            }));
        }
        settings::apply::<R, F, C, E>(input, state, egress, event, header)?;
        input.establish();
        return Ok(ControlFlow::Continue(()));
    }

    loop {
        use numbers::{Flags, ParseError, Type};
        let max = state.local.max_frame_size;
        if headers.pending().is_some() {
            return chain::run::<R, F, C, A, E>(input, headers, state, egress, event, max, source);
        }
        let header = match input.next_frame(max)? {
            Some(header) => header,
            None => match input.refill(source)? {
                Refill::Added => continue,
                Refill::Exhausted => return Ok(ControlFlow::Break(event)),
            },
        };
        let total = frame::HEADER_LEN + header.length.into_usize();
        match header.kind {
            Type::Settings => match frame::Ack::from(header.flags) {
                frame::Ack::Complete => acknowledge::<R, F, C, E>(headers, state, event, header)?,
                frame::Ack::Required => {
                    header.check_conn().map_err(conn::Error::ParseError)?;
                    if !header.length.into_u32().is_multiple_of(6) {
                        return Err(conn::Error::ParseError(ParseError::SettingsSize {
                            actual: header.length.into_usize(),
                            ack: frame::Ack::Required,
                        }));
                    }
                    settings::apply::<R, F, C, E>(input, state, egress, event, header)?;
                    return Ok(ControlFlow::Continue(()));
                }
            },
            Type::Ping => {
                let mut bytes = [0; 8];
                input.copy_frame(header, &mut bytes)?;
                let parsed =
                    payload::Ping::parse(header, &bytes).map_err(conn::Error::ParseError)?;
                match parsed.ack {
                    frame::Ack::Required => {
                        let pong = payload::Ping {
                            ack: frame::Ack::Complete,
                            opaque: parsed.opaque,
                        };
                        let wire = pong.wire_bytes();
                        let append = egress.outbound.try_append([&wire])?;
                        input
                            .bytes
                            .try_consume(total)
                            .map_err(conn::Error::Consume)?;
                        append.commit();
                        event.insert(event::Event::Ping {
                            ack: frame::Ack::Required,
                            opaque: parsed.opaque,
                        });
                        return Ok(ControlFlow::Continue(()));
                    }
                    frame::Ack::Complete => {
                        event.insert(event::Event::Ping {
                            ack: frame::Ack::Complete,
                            opaque: parsed.opaque,
                        });
                    }
                }
            }
            Type::GoAway => {
                if header.length.into_u32() < 8 {
                    return Err(conn::Error::ParseError(ParseError::FrameMinimum {
                        kind: Type::GoAway,
                        actual: header.length.into_usize(),
                        minimum: 8,
                    }));
                }
                let mut prefix = [0; 8];
                input.copy(frame::HEADER_LEN, &mut prefix)?;
                let parsed =
                    payload::GoAway::parse(header, &prefix).map_err(conn::Error::ParseError)?;
                let len = header.length.into_usize() - prefix.len();
                let debug = input.retain_data(frame::HEADER_LEN + prefix.len(), len)?;
                state.lifecycle.goaway_received = Some(parsed.error());
                event.insert(event::Event::GoAway {
                    last_stream_id: parsed.last(),
                    error: parsed.error(),
                    debug,
                });
            }
            Type::WindowUpdate => {
                use payload::WindowUpdate;
                let mut bytes = [0; 4];
                input.copy_frame(header, &mut bytes)?;
                let parsed =
                    WindowUpdate::parse(header, &bytes).map_err(conn::Error::ParseError)?;
                input
                    .bytes
                    .try_consume(total)
                    .map_err(conn::Error::Consume)?;
                let Some(proof) = parsed.stream_id.nonzero() else {
                    let blocked = state.flow.send_window.available() == 0;
                    state
                        .flow
                        .send_window
                        .increase(parsed.increment)
                        .map_err(conn::Error::Increase)?;
                    if blocked && state.flow.send_window.available() != 0 {
                        state.flow.mark_open();
                    }
                    continue;
                };
                let id = proof.get();
                let state::State {
                    active_streams: active,
                    stream_history: history,
                    ..
                } = &mut *state;
                match active.add_send(history, proof, parsed.increment)? {
                    registry::raw::Update::Applied => Ok(()),
                    registry::raw::Update::Past(history::Past::Idle) => {
                        Err(conn::Error::Protocol(conn::Protocol::Idle(id)))
                    }
                    registry::raw::Update::Past(history::Past::Closed) => Ok(()),
                }?;
                continue;
            }
            Type::Headers => {
                let sid = header.try_stream().map_err(conn::Error::ParseError)?;
                let (mut start, mut len) = input.unpadded(header)?;
                if header.flags.contains(Flags::PRIORITY) {
                    use layout::Priority;
                    if len < 5 {
                        return Err(conn::Error::ParseError(ParseError::FrameMinimum {
                            kind: Type::Headers,
                            actual: len,
                            minimum: 5,
                        }));
                    }
                    let mut bytes = [0; 5];
                    input.copy(start, &mut bytes)?;
                    Priority::read(&bytes)
                        .check(sid)
                        .map_err(conn::Error::ParseError)?;
                    start += bytes.len();
                    len -= bytes.len();
                }
                let boundary = if header.flags.contains(Flags::END_STREAM) {
                    Boundary::End
                } else {
                    Boundary::More
                };
                let chain = frame::Block::from_flags(header.flags);
                event = match admit::handle::<R, F, C, A, E>(
                    header::Input::Queued(&mut input.bytes, start..start + len, total),
                    headers,
                    state,
                    egress,
                    event,
                    sid,
                    (boundary, chain),
                )? {
                    ControlFlow::Continue(()) => return Ok(ControlFlow::Continue(())),
                    ControlFlow::Break(event) => event,
                };
                continue;
            }
            Type::Data => {
                state.receive(header, input, event, egress)?;
                return Ok(ControlFlow::Continue(()));
            }
            Type::Continuation => {
                return Err(conn::Error::Continuation(conn::Continuation::Unexpected(
                    header.stream_id,
                )));
            }
            Type::RstStream => {
                let mut bytes = [0; 4];
                input.copy_frame(header, &mut bytes)?;
                let parsed =
                    controls::RstStream::parse(header, &bytes).map_err(conn::Error::ParseError)?;
                input
                    .bytes
                    .try_consume(total)
                    .map_err(conn::Error::Consume)?;
                let proof = parsed.stream();
                let id = proof.get();

                let (key, resets) = match state
                    .active_streams
                    .store
                    .lookup(&state.stream_history, proof)
                {
                    registry::raw::Lookup::Class(history::Past::Idle) => {
                        return Err(conn::Error::Protocol(conn::Protocol::Idle(id)));
                    }
                    registry::raw::Lookup::Class(history::Past::Closed) => {
                        let retired = state.retire_write::<E>(egress, id);
                        if let Some(write) = retired {
                            event.insert(event::Event::EgressRetired { write });
                            return Ok(ControlFlow::Continue(()));
                        }
                        continue;
                    }
                    registry::raw::Lookup::Active(key, _) => {
                        let resets = state.lifecycle.peer_reset_count.next()?;
                        (key, resets)
                    }
                };
                let retired = state.retire_write::<E>(egress, key.id());
                state
                    .active_streams
                    .remove_key(key, matches!(Endpoint::of::<R>(), Endpoint::Server));
                event.insert(event::Event::StreamReset {
                    stream_id: key,
                    error: parsed.error(),
                    retired,
                    validation: None,
                });
                state.lifecycle.peer_reset_count = resets;
                return Ok(ControlFlow::Continue(()));
            }
            Type::PushPromise => {
                let stream = header.try_stream().map_err(conn::Error::ParseError)?;
                let (start, len) = input.unpadded(header)?;
                if len < 4 {
                    return Err(conn::Error::ParseError(ParseError::FrameMinimum {
                        kind: Type::PushPromise,
                        actual: len,
                        minimum: 4,
                    }));
                }
                let mut wire = [0; 4];
                input.copy(start, &mut wire)?;
                let promised = stream::Id::from_wire(u32::from_be_bytes(wire));
                let promised =
                    promised
                        .nonzero()
                        .ok_or(conn::Error::ParseError(ParseError::Promise {
                            stream: stream.get(),
                            promised,
                        }))?;
                let start = start + 4;
                let len = len - 4;
                let chain = frame::Block::from_flags(header.flags);
                if matches!(Endpoint::of::<R>(), Endpoint::Server) {
                    return Err(conn::Error::Protocol(conn::Protocol::Push(
                        conn::Push::Server,
                    )));
                }
                if matches!(state.local.enable_push, config::Push::Disabled)
                    && state.lifecycle.is_acked()
                {
                    return Err(conn::Error::Protocol(conn::Protocol::Push(
                        conn::Push::Disabled,
                    )));
                }
                let assoc = state
                    .active_streams
                    .association(&state.stream_history, stream)
                    .map_err(|cause| conn::Error::Protocol(conn::Protocol::Association(cause)))?;
                let input = header::Input::Queued(&mut input.bytes, start..start + len, total);
                if matches!(chain, frame::Block::End) {
                    let prepared = headers.prepare::<C, A>(&input, block::Kind::PushPromise)?;
                    input.consume()?;
                    fresh::commit_push::<R, F, E>(
                        stream,
                        promised,
                        assoc,
                        &mut egress.outbound,
                        state,
                        prepared,
                        event,
                    )?;
                    return Ok(ControlFlow::Continue(()));
                }
                let pending = headers::Pending {
                    stream_id: stream,
                    kind: headers::Kind::PushPromise {
                        promised,
                        associated: assoc,
                    },
                    continuations: headers::Continuation::ZERO,
                };
                headers.begin::<C, A>(Some(block::Kind::PushPromise), pending, input)?;
                continue;
            }
            Type::Priority => {
                use controls::Priority;
                let mut bytes = [0; 5];
                input.copy_frame(header, &mut bytes)?;
                Priority::read(header, &bytes).map_err(conn::Error::ParseError)?;
                input
                    .bytes
                    .try_consume(total)
                    .map_err(conn::Error::Consume)?;
                continue;
            }
        }
        input
            .bytes
            .try_consume(total)
            .map_err(conn::Error::Consume)?;
        return Ok(ControlFlow::Continue(()));
    }
}

pub(super) fn acknowledge<'a, 'd, R, F, C, E>(
    headers: &mut headers::Blocks<F, R>,
    state: &mut state::State<R>,
    event: mem::raw::Vacant<'a, event::Event<'d, R, Selected<F>, F::Block, E>>,
    header: layout::Header,
) -> Result<(), conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    E: event::Evidence,
{
    header.check_conn().map_err(conn::Error::ParseError)?;
    if header.length != numbers::Length::ZERO {
        return Err(conn::Error::ParseError(numbers::ParseError::SettingsSize {
            actual: header.length.into_usize(),
            ack: frame::Ack::Complete,
        }));
    }
    headers.acknowledge(state.local.header_table_size as usize)?;
    event.insert(event::Event::SettingsAck);
    state.lifecycle.mark_acked();
    Ok(())
}
