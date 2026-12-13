use core::{mem::MaybeUninit, ops::ControlFlow};

use o3::buffer::{resident, storage};
use sark_core::http::field::metadata::{block, section::rules};
use sark_core::life::session;

use crate::{
    Endpoint, conn,
    conn::{
        config, event,
        ingress::{
            events, header, headers, input,
            input::{Refill, Source as _},
        },
        machine::ops::state,
        outputs,
        registry::history::Past,
    },
    frame::{self, controls, layout, numbers, payload},
    stream,
};

use crate::conn::machine::decoder::{admit, chain, control, fresh, settings};

pub(super) fn step<'a, 'd, R, F, C, A, E>(
    input: &mut input::FrameInput<'d, C>,
    headers: &mut headers::Blocks<F, R>,
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'d>,
    mut event: super::Slot<'a, 'd, R, F, E>,
    source: &mut impl Iterator<Item = C>,
) -> super::Progress<'a, 'd, R, F, E>
where
    R: block::Initial,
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
        settings::apply(input, state, egress, header)?;
        event.insert(event::Event::SettingsApplied);
        input.establish();
        return Ok(ControlFlow::Continue(()));
    }

    loop {
        use numbers::{Flags, ParseError, Type};
        if let Some(head) = headers.pending() {
            return chain::run::<R, F, C, A, E>(input, headers, state, egress, event, head, source);
        }
        let max = state.local.max_frame_size;
        let header = match input.next_frame(max)? {
            Some(header) => header,
            None => match input.refill(source)? {
                Refill::Added => continue,
                Refill::Exhausted => return Ok(ControlFlow::Break(event)),
            },
        };
        let total = frame::HEADER_LEN + header.length.into_usize();
        match header.kind {
            Type::Settings => {
                let ack = control::settings(input, headers, state, egress, header)?;
                event.insert(match ack {
                    frame::Ack::Required => event::Event::SettingsApplied,
                    frame::Ack::Complete => event::Event::SettingsAck,
                });
                return Ok(ControlFlow::Continue(()));
            }
            Type::Ping => {
                let ping = control::ping(input, egress, header)?;
                event.insert(event::Event::Ping {
                    ack: ping.ack,
                    opaque: ping.opaque,
                });
                return Ok(ControlFlow::Continue(()));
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
                event.insert(state.lifecycle.receive(
                    parsed,
                    input,
                    frame::HEADER_LEN + prefix.len(),
                    len,
                )?);
            }
            Type::WindowUpdate => {
                control::window(input, state, header)?;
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
                let chain = frame::Block::from_flags(header.flags);
                event = match admit::handle::<R, F, C, A, E>(
                    header::Input::Queued(&mut input.bytes, start..start + len, total),
                    headers,
                    state,
                    egress,
                    event,
                    sid,
                    (header.boundary(), chain),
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
                use crate::conn::registry::states::Transition;

                let parsed = controls::RstStream::read(
                    header,
                    input.fixed(header, &mut MaybeUninit::uninit())?,
                )
                .map_err(conn::Error::ParseError)?;
                input.consume(total)?;
                let proof = parsed.stream();
                let id = proof.get();

                let streams = &mut state.active_streams;
                let active =
                    match Transition::find(&mut streams.store, &state.stream_history, proof) {
                        Ok(active) => active,
                        Err(Past::Idle) => {
                            return Err(conn::Error::Protocol(conn::Protocol::Idle(id)));
                        }
                        Err(Past::Closed) => {
                            let mut retired = None;
                            egress.retire::<E>(id, &mut state.flow, &mut retired);
                            if let Some(write) = retired {
                                event.insert(event::Event::EgressRetired { write });
                                return Ok(ControlFlow::Continue(()));
                            }
                            continue;
                        }
                    };
                let resets = state.lifecycle.peer_reset_count.next()?;
                let mut retired = None;
                egress.retire::<E>(id, &mut state.flow, &mut retired);
                events::Reset::new(event, None).commit(active.key(), parsed.error(), retired);
                active.remove(matches!(Endpoint::of::<R>(), Endpoint::Server));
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
                control::priority(input, header)?;
                continue;
            }
        }
        input.consume(total)?;
        return Ok(ControlFlow::Continue(()));
    }
}
