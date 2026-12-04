use core::ops::ControlFlow;
use o3::mem;

use sark_core::{
    life::session,
    manifold::stream::{Boundary, Section},
};
use sark_http::field::metadata::{
    block,
    section::{rules, state::Selected},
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

enum Opening<'s, 'h, R: crate::Role> {
    Open(registry::raw::Vacant<'s>, history::Peer<'h, R>),
    Refuse(history::Peer<'h, R>),
    Reset(numbers::ErrorCode),
}

pub(super) fn handle<'a, 'd, R, F, C, A, E>(
    input: header::Input<'_, '_, C>,
    headers: &mut headers::Blocks<F, R>,
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'d>,
    event: mem::raw::Vacant<'a, event::Event<'d, R, Selected<F>, F::Block, E>>,
    stream: stream::Nonzero,
    mode: (Boundary, impl Into<frame::Block>),
) -> Result<
    ControlFlow<mem::raw::Vacant<'a, event::Event<'d, R, Selected<F>, F::Block, E>>>,
    conn::Error,
>
where
    R: crate::Role,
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
    let limit = match local.max_concurrent_streams {
        Some(limit) => limit as usize,
        None => usize::MAX,
    };
    let outcome;
    'open: {
        let admitted = registry::raw::Admission::new(
            &mut active.store,
            &mut active.send_wakes,
            history,
            stream,
            limit,
        );
        let opening = match admitted {
            registry::raw::Admission::Active(entry) => {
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
                        let key = entry.key();
                        entry.reset(
                            error,
                            &mut active.pending_reset,
                            &mut active.reset_count,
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
                        &mut active.pending_reset,
                        &mut active.reset_count,
                    )?
                };
                outcome = done;
                break 'open;
            }
            registry::raw::Admission::Exhausted(id) => {
                return Err(conn::Error::Admission(conn::Admission::IdentityExhausted(
                    id,
                )));
            }
            registry::raw::Admission::Full(_) | registry::raw::Admission::Open(_, _)
                if matches!(Endpoint::of::<R>(), Endpoint::Client) =>
            {
                return Err(conn::Error::Protocol(conn::Protocol::Idle(id)));
            }
            registry::raw::Admission::Past(history::Past::Closed) => {
                Opening::Reset(numbers::ErrorCode::StreamClosed)
            }
            registry::raw::Admission::Past(history::Past::Idle) => {
                return Err(conn::Error::Protocol(conn::Protocol::Peer {
                    actual: id,
                    last: history.last_peer_id(),
                    endpoint: Endpoint::of::<R>(),
                }));
            }
            registry::raw::Admission::Full(opening) => Opening::Refuse(opening),
            registry::raw::Admission::Open(vacant, opening) => {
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
                Opening::Refuse(opening) => opening.commit(),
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
        fresh::fresh::<R, F, E>(
            vacant,
            opening,
            prepared,
            event,
            local,
            peer,
            boundary,
            matches!(Endpoint::of::<R>(), Endpoint::Server),
            &mut egress.outbound,
            id,
        )?;
        outcome = Outcome::Done;
    }
    match outcome {
        Outcome::Done => {}
        Outcome::Reset(key, error, notify) => {
            state.finish_reset(egress, key, error, notify)?;
        }
    }
    Ok(ControlFlow::Continue(()))
}
