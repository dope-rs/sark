use core::ops::ControlFlow;

use sark_core::http::field::metadata::{
    block,
    hpack::decode::Admission,
    section::{rules, state::decode::Final},
};
use sark_core::{
    life::session,
    manifold::stream::{Boundary, Section},
};

use crate::{
    Endpoint, conn,
    conn::{
        event,
        ingress::{events, header, headers},
        machine::ops::state,
        outputs, registry,
        registry::history,
    },
    frame::{self, numbers},
    stream,
};

use crate::conn::machine::decoder::{
    complete::{self, Outcome},
    fresh,
};

mod source;
pub(super) use source::Source;

enum Opening<'s, 'h, R: block::Initial> {
    Open(registry::Vacant<'s, R>, history::Peer<'h, R>),
    Refuse(history::Peer<'h, R>),
    Reset(numbers::ErrorCode),
}

pub(super) fn handle<'a, 'd, R, F, C, A, E>(
    input: header::Input<'_, '_, C>,
    headers: &mut headers::Blocks<F, R>,
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'d>,
    event: super::Slot<'a, 'd, R, F, E>,
    stream: stream::Nonzero,
    mode: (Boundary, impl Into<frame::Block>),
) -> super::Progress<'a, 'd, R, F, E>
where
    R: block::Initial,
    F: rules::Policy,
    C: session::Storage,
    A: rules::Push,
    E: event::Evidence,
{
    let (boundary, chain) = mode;
    let chain = chain.into();
    let id = stream.get();
    let state::State {
        local,
        peer,
        lifecycle: life,
        active_streams: active,
        stream_history: history,
        ..
    } = &mut *state;
    let outcome;
    'open: {
        let admitted = registry::Admission::new(
            &mut active.store,
            history,
            stream,
            local.max_concurrent_streams.get(),
        );
        let opening = match admitted {
            registry::Admission::Active(entry) => {
                let done = 'active: {
                    let section = entry.get().section();
                    let action =
                        if matches!((section, boundary), (Section::Trailing, Boundary::More)) {
                            headers::Action::Reset(numbers::ErrorCode::ProtocolError)
                        } else {
                            headers::Action::Deliver
                        };
                    if matches!(chain, frame::Block::More) {
                        let pending = headers::Pending {
                            stream_id: stream,
                            kind: headers::Kind::Headers {
                                boundary,
                                section,
                                action,
                            },
                            continuations: headers::Continuation::ZERO,
                        };
                        let kind = match action {
                            headers::Action::Deliver => Some(header::kind(section)),
                            headers::Action::Reset(_) => None,
                        };
                        headers.begin::<C, A>(kind, pending, input)?;
                        return Ok(ControlFlow::Break(event));
                    }
                    if let headers::Action::Reset(error) = action {
                        let vacancy = event;
                        headers.discard(input)?;
                        let reset = events::Reset::new(vacancy, None);
                        let (key, _) = entry.reset(
                            error,
                            &mut active.pending,
                            matches!(Endpoint::of::<R>(), Endpoint::Server),
                        );
                        break 'active Outcome::Reset(key, error, Some(reset));
                    }
                    let prepared = headers.prepare::<C, A>(&input, header::kind(section))?;
                    input.consume()?;
                    complete::complete::<R, F, E>(
                        entry,
                        prepared,
                        event,
                        boundary,
                        matches!(Endpoint::of::<R>(), Endpoint::Server),
                        &mut active.pending,
                    )?
                };
                outcome = done;
                break 'open;
            }
            registry::Admission::Full(_) | registry::Admission::Open(_, _)
                if matches!(Endpoint::of::<R>(), Endpoint::Client) =>
            {
                return Err(conn::Error::Protocol(conn::Protocol::Idle(id)));
            }
            registry::Admission::Past(history::Past::Closed) => {
                Opening::Reset(numbers::ErrorCode::StreamClosed)
            }
            registry::Admission::Past(history::Past::Idle) => {
                return Err(conn::Error::Protocol(conn::Protocol::Peer {
                    actual: id,
                    last: history.last_peer_id(),
                    endpoint: Endpoint::of::<R>(),
                }));
            }
            registry::Admission::Full(opening) => Opening::Refuse(opening),
            registry::Admission::Open(vacant, opening) => {
                if life.is_goaway() {
                    Opening::Refuse(opening)
                } else {
                    Opening::Open(vacant, opening)
                }
            }
        };
        let action = match &opening {
            Opening::Open(_, _) => headers::Action::Deliver,
            Opening::Refuse(_) => headers::Action::Reset(numbers::ErrorCode::RefusedStream),
            Opening::Reset(error) => headers::Action::Reset(*error),
        };
        if matches!(chain, frame::Block::More) {
            let pending = headers::Pending {
                stream_id: stream,
                kind: headers::Kind::Headers {
                    boundary,
                    section: Section::Initial,
                    action,
                },
                continuations: headers::Continuation::ZERO,
            };
            let kind = match action {
                headers::Action::Deliver => Some(block::Kind::Initial),
                headers::Action::Reset(_) => None,
            };
            headers.begin::<C, A>(kind, pending, input)?;
            match opening {
                Opening::Open(vacant, opening) => {
                    vacant.insert(
                        stream::Lifecycle::new(),
                        peer.initial_window_size,
                        local.initial_window_size,
                        0,
                        false,
                    );
                    opening.commit();
                }
                Opening::Refuse(opening) => {
                    opening.commit();
                }
                Opening::Reset(_) => {}
            }
            return Ok(ControlFlow::Break(event));
        }
        let (vacant, opening) = match opening {
            Opening::Open(vacant, opening) => (vacant, opening),
            Opening::Refuse(opening) => {
                headers.discard(input)?;
                opening.commit();
                egress
                    .outbound
                    .reset(id, numbers::ErrorCode::RefusedStream)?;
                return Ok(ControlFlow::Break(event));
            }
            Opening::Reset(error) => {
                headers.discard(input)?;
                egress.outbound.reset(id, error)?;
                return Ok(ControlFlow::Break(event));
            }
        };
        let prepared = headers.prepare::<C, A>(&input, block::Kind::Initial)?;
        input.consume()?;
        outcome = Outcome::Done;
        let cause = match prepared {
            (Final::Initial(head, framing), Admission::Admitted) => {
                match fresh::open(vacant, framing, (peer, local), boundary) {
                    Ok(key) => {
                        opening.commit();
                        event.insert(event::Event::Head {
                            stream_id: key,
                            head,
                            boundary,
                        });
                        break 'open;
                    }
                    Err(error) => error,
                }
            }
            (Final::Other(head, framing), Admission::Admitted) => {
                match fresh::open(vacant, framing, (peer, local), boundary) {
                    Ok(key) => {
                        opening.commit();
                        event.insert(event::Event::Trailers {
                            stream_id: key,
                            head,
                            boundary,
                        });
                        break 'open;
                    }
                    Err(error) => error,
                }
            }
            (head, _) => {
                drop(head);
                numbers::ErrorCode::ProtocolError
            }
        };
        egress.outbound.reset(opening.commit(), cause)?;
    }
    match outcome {
        Outcome::Done => {}
        Outcome::Reset(key, error, notify) => {
            state.finish_reset(egress, key, error, notify)?;
        }
    }
    Ok(ControlFlow::Continue(()))
}
