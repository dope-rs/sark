use core::ops::ControlFlow;
use dope_quic::wire::{stream::Id, varint::VarInt};
use sark_core::manifold::stream::Boundary;
use sark_http::{
    self,
    field::metadata::{
        block::{self, Response},
        section::{
            rules,
            state::{
                Selected,
                decode::{Final, Head},
            },
        },
    },
    payload::response::Method,
};

use crate::{
    conn,
    conn::{
        event,
        io::ingress::{
            self, Parts,
            receive::Recv,
            stream::{Barrier, decoder},
        },
        push,
    },
    frame,
    qpack::{self, identity::Identity},
};

#[derive(Default)]
pub(in crate::conn) struct State {
    phase: event::Phase,
    content: block::Content,
    remaining: u64,
    required: Option<qpack::Reference>,
    pub(super) method: Option<Method>,
    pub(super) data_barrier: Barrier,
}

impl State {
    pub(super) fn request(method: Method) -> Self {
        Self {
            method: Some(method),
            ..Self::default()
        }
    }

    fn receive(&self, stream: Id, bytes: usize, boundary: Boundary) -> Result<u64, conn::Error> {
        self.content
            .receive(self.remaining, bytes, matches!(boundary, Boundary::End))
            .map_err(|error| conn::Error::Content {
                stream_id: stream.get(),
                error,
            })
    }

    fn violation<const PUSH: bool>(
        &self,
        stream: Id,
        kind: u64,
        role: event::Role,
    ) -> event::Violation {
        let site = if PUSH {
            event::Site::Push(self.phase)
        } else {
            event::Site::Request(self.phase)
        };
        event::Violation::Receive(event::Frame {
            stream_id: stream.get(),
            kind,
            role,
            site,
        })
    }
}

pub(in crate::conn::io::ingress) fn ingest<
    'd,
    const PUSH: bool,
    P: rules::Policy,
    A: rules::Push,
    H: block::Initial,
>(
    parts: &mut Parts<'_, 'd, P, A, H>,
    stream: Id,
    recv: &mut Recv<'d>,
    state: &mut State,
    push_id: u64,
    boundary: Boundary,
    released: &mut usize,
) -> Result<Option<Id>, conn::Error> {
    let role = if H::REQUEST {
        event::Role::Server
    } else {
        event::Role::Client
    };
    if state.data_barrier == Barrier::Discarding {
        if parts.ingress.events.is_full()
            || recv.has_credit() && parts.ingress.receive_credits.is_full()
        {
            parts.park(stream, recv)?;
            return Ok(None);
        }
        *released = conn::try_add_credit(*released, recv.clear(&mut parts.ingress.budget)?)?;
        if matches!(boundary, Boundary::End) {
            ingress::try_event(&mut parts.ingress.events)?.push_back(event::Event::Finished {
                stream_id: recv.token,
            });
        }
        return Ok(None);
    }
    let mut emitted = Boundary::More;
    let mut wake = None;
    if !recv.buf.is_empty() || recv.decoder.is_pending() {
        if parts.ingress.events.is_full()
            || recv.has_credit() && parts.ingress.receive_credits.is_full()
        {
            parts.park(stream, recv)?;
            return Ok(None);
        }
        let Some(frame::Read {
            frame,
            consumed: n,
            next,
        }) = recv.decode_frame(stream, parts.settings.max_frame_size)?
        else {
            return Ok(None);
        };
        let edge = if matches!(boundary, Boundary::End) && n == crate::Source::len(&recv.buf) {
            Boundary::End
        } else {
            Boundary::More
        };
        let message = event::Message::new(recv.token, edge);
        match frame {
            frame::Decoded::Headers(block) => {
                let kind = match state.phase {
                    event::Phase::Idle => block::Kind::Initial,
                    event::Phase::Headers | event::Phase::Data => block::Kind::Trailers,
                    event::Phase::Trailers => {
                        return Err(conn::Error::FrameUnexpected(state.violation::<PUSH>(
                            stream,
                            frame::TYPE_HEADERS.get(),
                            role,
                        )));
                    }
                };
                let progress = if PUSH {
                    headers::<true, P, A, H, Response, _, _>(
                        parts,
                        state,
                        stream,
                        &block,
                        kind,
                        (message, push_id),
                        edge,
                    )?
                } else {
                    headers::<false, P, A, H, H, _, _>(
                        parts, state, stream, &block, kind, message, edge,
                    )?
                };
                match progress {
                    ControlFlow::Continue(()) => emitted = edge,
                    ControlFlow::Break(decoder::Wait::Qpack) => return Ok(None),
                    ControlFlow::Break(decoder::Wait::Feedback) => {
                        parts.defer(stream, recv)?;
                        return Ok(None);
                    }
                }
            }
            frame::Decoded::Data(data) => {
                if !matches!(state.phase, event::Phase::Headers | event::Phase::Data) {
                    return Err(conn::Error::FrameUnexpected(state.violation::<PUSH>(
                        stream,
                        frame::TYPE_DATA.get(),
                        role,
                    )));
                }
                let left = state.receive(stream, data.len(), edge)?;
                if data.is_empty() && next.is_pending() {
                    recv.consume(n, released, &mut parts.ingress.budget)?;
                    recv.decoder = next;
                    state.phase = event::Phase::Data;
                    return Ok(None);
                }
                let vacancy = ingress::try_event(&mut parts.ingress.events)?;
                state.phase = event::Phase::Data;
                let (data, ready) =
                    recv.take_payload(data, parts.ingress.data_credit, &mut parts.ingress.budget)?;
                recv.decoder = next;
                *released = conn::try_add_credit(*released, ready)?;
                state.remaining = left;
                let event = if PUSH {
                    event::Event::PushData {
                        message,
                        push_id,
                        data,
                    }
                } else {
                    event::Event::Data { message, data }
                };
                vacancy.push_back(event);
                if matches!(parts.ingress.data_credit, conn::CreditMode::Held)
                    && matches!(edge, Boundary::More)
                {
                    state.data_barrier = Barrier::Queued;
                    return Ok(None);
                }
                if !recv.buf.is_empty() {
                    parts.park(stream, recv)?;
                }
                return Ok(None);
            }
            frame::Decoded::Unknown { .. } => {}
            frame::Decoded::PushPromise { push_id, block } => {
                if PUSH || role != event::Role::Client || state.content == block::Content::Tunnel {
                    return Err(conn::Error::FrameUnexpected(state.violation::<PUSH>(
                        stream,
                        frame::TYPE_PUSH_PROMISE.get(),
                        role,
                    )));
                }
                if matches!(edge, Boundary::End) {
                    state.receive(stream, 0, edge)?;
                }
                push::check(push_id.get(), parts.session.max_push_id).map_err(conn::Error::Push)?;
                match promise::<P, A, H, _>(parts, state, stream, &block, push_id, message, edge)? {
                    ControlFlow::Continue((ready, edge)) => {
                        wake = ready;
                        emitted = edge;
                    }
                    ControlFlow::Break(decoder::Wait::Qpack) => return Ok(None),
                    ControlFlow::Break(decoder::Wait::Feedback) => {
                        parts.defer(stream, recv)?;
                        return Ok(None);
                    }
                }
            }
            frame => {
                return Err(conn::Error::FrameUnexpected(state.violation::<PUSH>(
                    stream,
                    frame.kind(),
                    role,
                )));
            }
        }
        recv.consume(n, released, &mut parts.ingress.budget)?;
        state.required = None;
        recv.decoder = next;
    }
    if !recv.buf.is_empty() {
        parts.park(stream, recv)?;
        return Ok(wake);
    }
    if matches!(boundary, Boundary::End) {
        if state.phase == event::Phase::Idle {
            return Err(conn::Error::MessageMissing {
                stream_id: stream.get(),
            });
        }
        if matches!(emitted, Boundary::More) {
            if parts.ingress.events.is_full() {
                parts.park(stream, recv)?;
                return Ok(wake);
            }
            state.receive(stream, 0, Boundary::End)?;
            ingress::try_event(&mut parts.ingress.events)?.push_back(event::Event::Finished {
                stream_id: recv.token,
            });
        }
    }
    Ok(wake)
}

fn headers<'d, const PUSH: bool, P, A, H, C, K, S>(
    parts: &mut Parts<'_, 'd, P, A, H>,
    state: &mut State,
    stream: Id,
    source: &S,
    kind: block::Kind,
    key: K,
    boundary: Boundary,
) -> Result<ControlFlow<decoder::Wait>, conn::Error>
where
    P: rules::Policy,
    A: rules::Push,
    H: block::Initial,
    C: block::Initial,
    S: crate::Source + ?Sized,
    event::Event<'d, Selected<P>, P::Block, event::Token, Id, H>:
        From<(K, Head<P, C>)> + From<(Head<P, ()>, K)>,
{
    let decoded = match decoder::section::<P, A, H, C, S>(
        parts,
        stream,
        source,
        &mut state.required,
        kind,
        None,
    )? {
        ControlFlow::Break(wait) => return Ok(ControlFlow::Break(wait)),
        ControlFlow::Continue(decoded) => decoded,
    };
    match decoded {
        Final::Initial(head, framing) => {
            let interim = head.control().is_interim();
            if interim && matches!(boundary, Boundary::End) {
                return Err(conn::Error::MessageMissing {
                    stream_id: stream.get(),
                });
            }
            let Some(method) = framing.method().or(state.method) else {
                return Err(conn::Error::Malformed {
                    stream_id: stream.get(),
                    kind: conn::Kind::for_phase::<C>(kind),
                });
            };
            let (content, left) =
                framing
                    .content(method)
                    .map_err(|error| conn::Error::Content {
                        stream_id: stream.get(),
                        error,
                    })?;
            let left = content
                .receive(left, 0, matches!(boundary, Boundary::End))
                .map_err(|error| conn::Error::Content {
                    stream_id: stream.get(),
                    error,
                })?;
            let vacancy = ingress::try_event(&mut parts.ingress.events)?;
            state.phase = if interim {
                event::Phase::Idle
            } else {
                event::Phase::Headers
            };
            if !interim {
                state.content = content;
                state.remaining = left;
            }
            state.method = Some(method);
            vacancy.push_back(event::Event::from((key, head)));
        }
        Final::Other(head, _) => {
            let role = if H::REQUEST {
                event::Role::Server
            } else {
                event::Role::Client
            };
            if state.content == block::Content::Tunnel {
                return Err(conn::Error::FrameUnexpected(state.violation::<PUSH>(
                    stream,
                    frame::TYPE_HEADERS.get(),
                    role,
                )));
            }
            state
                .content
                .trailers(state.remaining)
                .map_err(|error| conn::Error::Content {
                    stream_id: stream.get(),
                    error,
                })?;
            let vacancy = ingress::try_event(&mut parts.ingress.events)?;
            state.phase = event::Phase::Trailers;
            vacancy.push_back(event::Event::from((head, key)));
        }
        Final::Rejected(rejected) => {
            return Err(
                if rejected.validation().1 == block::Validation::RejectPush {
                    conn::Error::PushRejected {
                        stream_id: stream.get(),
                    }
                } else {
                    conn::Error::Malformed {
                        stream_id: stream.get(),
                        kind: conn::Kind::for_phase::<C>(kind),
                    }
                },
            );
        }
    }
    Ok(ControlFlow::Continue(()))
}

fn promise<'d, P, A, H, S>(
    parts: &mut Parts<'_, 'd, P, A, H>,
    state: &mut State,
    stream: Id,
    source: &S,
    push_id: VarInt,
    message: event::Message<event::Token>,
    boundary: Boundary,
) -> Result<ControlFlow<decoder::Wait, (Option<Id>, Boundary)>, conn::Error>
where
    P: rules::Policy,
    A: rules::Push,
    H: block::Initial,
    S: crate::Source + ?Sized,
{
    let mut identity = Identity::new();
    let decoded = match decoder::section::<P, A, H, H, S>(
        parts,
        stream,
        source,
        &mut state.required,
        block::Kind::PushPromise,
        Some(&mut identity),
    )? {
        ControlFlow::Break(wait) => return Ok(ControlFlow::Break(wait)),
        ControlFlow::Continue(decoded) => decoded,
    };
    let ready = match decoded {
        Final::Initial(head, framing) => {
            publish_promise(parts, stream, push_id, message, identity, head, framing)?
        }
        Final::Other(head, framing) => {
            publish_promise(parts, stream, push_id, message, identity, head, framing)?
        }
        Final::Rejected(rejected) => {
            if rejected.validation().1 == block::Validation::RejectPush {
                drop(rejected);
                parts.cancel_push(push_id)?;
                return Ok(ControlFlow::Continue((None, Boundary::More)));
            }
            return Err(conn::Error::Malformed {
                stream_id: stream.get(),
                kind: conn::Kind::PushPromise,
            });
        }
    };
    Ok(ControlFlow::Continue((ready, boundary)))
}

fn publish_promise<'d, P, A, H, C>(
    parts: &mut Parts<'_, 'd, P, A, H>,
    stream: Id,
    push_id: VarInt,
    message: event::Message<event::Token>,
    identity: Identity,
    head: Head<P, C>,
    framing: block::Framing,
) -> Result<Option<Id>, conn::Error>
where
    P: rules::Policy,
    A: rules::Push,
    H: block::Initial,
{
    let method = framing.method().ok_or(conn::Error::Malformed {
        stream_id: stream.get(),
        kind: conn::Kind::PushPromise,
    })?;
    let wake = parts
        .session
        .pushes
        .promised(push_id, identity, method)
        .map_err(conn::Error::Push)?;
    ingress::try_event(&mut parts.ingress.events)?.push_back(event::Event::PushPromise {
        message,
        push_id: push_id.get(),
        head: head.discard_control(),
    });
    Ok(wake)
}
