use core::ops::ControlFlow;
use sark_core::{
    http::field::metadata::{block, section::rules},
    life::session,
    manifold::stream::{Boundary, Section},
};

use crate::{
    Endpoint, conn,
    conn::{
        event,
        ingress::{header, headers},
        machine::{
            decoder::{complete, fresh},
            ops::state,
        },
        outputs,
        registry::{Admission, history::Past},
    },
    frame::{self, numbers::ErrorCode},
    stream,
};

mod source;
pub(super) use source::Source;

pub(super) fn handle<'a, 'd, R, F, C, A, E>(
    input: header::Input<'_, '_, C>,
    headers: &mut headers::Blocks<F, R>,
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'d>,
    event: super::Slot<'a, 'd, R, F, E>,
    stream: stream::Nonzero,
    (boundary, chain): (Boundary, impl Into<frame::Block>),
) -> super::Progress<'a, 'd, R, F, E>
where
    R: block::Initial,
    F: rules::Policy,
    C: session::Storage,
    A: rules::Push,
    E: event::Evidence,
{
    use headers::Action::{Deliver, Reset};

    let id = stream.get();
    let state::State {
        local,
        peer,
        lifecycle: life,
        active_streams: active,
        stream_history: history,
        ..
    } = &mut *state;
    let slot = Admission::new(
        &mut active.store,
        history,
        stream,
        local.max_concurrent_streams.get(),
    );
    let (section, action) = match &slot {
        Admission::Active(entry) => {
            let section = entry.get().section();
            let action = match (section, boundary) {
                (Section::Trailing, Boundary::More) => Reset(ErrorCode::ProtocolError),
                _ => Deliver,
            };
            (section, action)
        }
        Admission::Full(_) | Admission::Open(_, _)
            if matches!(Endpoint::of::<R>(), Endpoint::Client) =>
        {
            return Err(conn::Error::Protocol(conn::Protocol::Idle(id)));
        }
        Admission::Past(Past::Idle) => {
            return Err(conn::Error::Protocol(conn::Protocol::Peer {
                actual: id,
                last: history.last_peer_id(),
                endpoint: Endpoint::of::<R>(),
            }));
        }
        Admission::Past(Past::Closed) => (Section::Initial, Reset(ErrorCode::StreamClosed)),
        Admission::Open(_, _) if !life.is_goaway() => (Section::Initial, Deliver),
        Admission::Full(_) | Admission::Open(_, _) => {
            (Section::Initial, Reset(ErrorCode::RefusedStream))
        }
    };
    if matches!(chain.into(), frame::Block::More) {
        let pending = headers::Pending {
            stream_id: stream,
            kind: headers::Kind::Headers {
                boundary,
                section,
                action,
            },
            continuations: headers::Continuation::ZERO,
        };
        let kind = (action == Deliver).then_some(header::kind(section));
        headers.begin::<C, A>(kind, pending, input)?;
        match slot {
            Admission::Open(vacant, opening) => {
                if action == Deliver {
                    vacant.insert(
                        stream::Lifecycle::new(),
                        peer.initial_window_size,
                        local.initial_window_size,
                        0,
                        false,
                    );
                }
                opening.commit();
            }
            Admission::Full(opening) => {
                opening.commit();
            }
            Admission::Active(_) | Admission::Past(_) => {}
        }
        return Ok(ControlFlow::Break(event));
    }
    let (error, opening) = match slot {
        Admission::Active(entry) => {
            let done = match action {
                Reset(error) => {
                    headers.discard(input)?;
                    complete::rejected(entry, event, None, error, &mut active.pending)
                }
                Deliver => {
                    let decoded = headers.prepare::<C, A>(&input, header::kind(section))?;
                    input.consume()?;
                    complete::complete(entry, decoded, event, boundary, &mut active.pending)?
                }
            };
            complete::finish(done, state, egress)?;
            return Ok(ControlFlow::Continue(()));
        }
        Admission::Open(vacant, opening) if action == Deliver => {
            let decoded = headers.prepare::<C, A>(&input, block::Kind::Initial)?;
            input.consume()?;
            let result = fresh::open(vacant, decoded, (peer, local), boundary, event);
            let id = opening.commit();
            if let Err(cause) = result {
                egress.outbound.reset(id, cause)?;
            }
            return Ok(ControlFlow::Continue(()));
        }
        Admission::Full(opening) | Admission::Open(_, opening) => {
            (ErrorCode::RefusedStream, Some(opening))
        }
        Admission::Past(_) => (ErrorCode::StreamClosed, None),
    };
    headers.discard(input)?;
    if let Some(opening) = opening {
        opening.commit();
    }
    egress.outbound.reset(id, error)?;
    Ok(ControlFlow::Break(event))
}
