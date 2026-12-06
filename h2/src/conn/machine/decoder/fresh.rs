use sark_core::manifold::stream::Boundary;
use sark_http::{
    field::metadata::{
        block,
        hpack::decode::Admission,
        section::{rules, state::decode::Final},
    },
    payload::response::Method,
};

use crate::{
    Endpoint, conn,
    conn::{config, event, machine::ops::state, outputs, registry, registry::history},
    frame::numbers,
    stream,
};

use crate::conn::machine::decoder::complete;

pub(super) fn fresh<'d, R: block::Initial, F: rules::Policy, E: event::Evidence>(
    vacant: registry::Vacant<'_>,
    opening: history::Peer<'_, R>,
    decoded: (Final<F, R>, Admission),
    slot: super::Slot<'_, 'd, R, F, E>,
    (peer, local): (&config::Settings, &config::Settings),
    boundary: Boundary,
    outbound: &mut outputs::Outbound<'d>,
) -> Result<(), conn::Error> {
    let open = |framing: block::Framing| {
        let (content, left) = complete::content(framing, Method::Other, boundary)?;
        Ok(vacant.insert(
            stream::Lifecycle::open_remote(boundary, framing.method(), content),
            peer.initial_window_size,
            local.initial_window_size,
            left,
            matches!(boundary, Boundary::End),
        ))
    };
    let cause = 'open: {
        match decoded {
            (Final::Initial(head, framing), Admission::Admitted) => {
                let key = match open(framing) {
                    Ok(key) => key,
                    Err(cause) => break 'open cause,
                };
                opening.commit();
                slot.insert(event::Event::Head {
                    stream_id: key,
                    head,
                    boundary,
                });
            }
            (Final::Other(head, framing), Admission::Admitted) => {
                let key = match open(framing) {
                    Ok(key) => key,
                    Err(cause) => break 'open cause,
                };
                opening.commit();
                slot.insert(event::Event::Trailers {
                    stream_id: key,
                    head,
                    boundary,
                });
            }
            (head, _) => {
                drop(head);
                break 'open numbers::ErrorCode::ProtocolError;
            }
        }
        return Ok(());
    };
    outbound.reset(opening.commit(), cause)
}

pub(super) fn commit_push<'d, R: block::Initial, F: rules::Policy, E: event::Evidence>(
    stream: stream::Nonzero,
    promised: stream::Nonzero,
    assoc: registry::raw::Association,
    outbound: &mut outputs::Outbound<'d>,
    state: &mut state::State<R>,
    decoded: (Final<F, R>, Admission),
    slot: super::Slot<'_, 'd, R, F, E>,
) -> Result<(), conn::Error> {
    let state::State {
        local,
        peer,
        active_streams: streams,
        stream_history: seen,
        lifecycle: life,
        ..
    } = state;
    let goaway = life.is_goaway();
    match assoc {
        registry::raw::Association => {}
    }
    let id = stream.get();
    let target = promised.get();
    let limit = match local.max_concurrent_streams {
        Some(limit) => limit as usize,
        None => usize::MAX,
    };
    let (vacant, opening) = match registry::Admission::new(
        &mut streams.store,
        &mut streams.send_wakes,
        seen,
        promised,
        limit,
    ) {
        registry::Admission::Exhausted(id) => {
            drop(decoded);
            return Err(conn::Error::Admission(conn::Admission::IdentityExhausted(
                id,
            )));
        }
        registry::Admission::Active(_) | registry::Admission::Past(_) => {
            drop(decoded);
            return Err(conn::Error::Protocol(conn::Protocol::Peer {
                actual: target,
                last: seen.last_peer_id(),
                endpoint: Endpoint::of::<R>(),
            }));
        }
        registry::Admission::Full(opening) => {
            let error = if matches!(
                &decoded,
                (Final::Initial(..) | Final::Other(..), Admission::Admitted)
            ) {
                numbers::ErrorCode::RefusedStream
            } else {
                numbers::ErrorCode::ProtocolError
            };
            drop(decoded);
            return outbound.reset(opening.commit(), error);
        }
        registry::Admission::Open(vacant, opening) if !goaway => (vacant, opening),
        registry::Admission::Open(_, opening) => {
            drop(decoded);
            return outbound.reset(opening.commit(), numbers::ErrorCode::RefusedStream);
        }
    };
    let (head, framing) = match decoded {
        (Final::Initial(head, framing), Admission::Admitted) => (head.discard_control(), framing),
        (Final::Other(head, framing), Admission::Admitted) => (head, framing),
        (head, _) => {
            drop(head);
            return outbound.reset(opening.commit(), numbers::ErrorCode::ProtocolError);
        }
    };
    let mut life = stream::Lifecycle::reserved();
    life.method = framing.method();
    let key = vacant.insert(
        life,
        peer.initial_window_size,
        local.initial_window_size,
        0,
        false,
    );
    opening.commit();
    slot.insert(event::Event::PushPromise {
        stream_id: id,
        promised_stream_id: key,
        head,
    });
    Ok(())
}
