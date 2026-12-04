use o3::mem;
use sark_core::manifold::stream::Boundary;
use sark_http::{
    field::metadata::{
        block,
        hpack::decode::Admission,
        section::{
            rules,
            state::{Selected, decode::Final},
        },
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

fn refuse<R: crate::Role>(
    opening: history::Peer<'_, R>,
    outbound: &mut outputs::Outbound<'_>,
    id: stream::Id,
    error: numbers::ErrorCode,
) -> Result<(), conn::Error> {
    opening.commit();
    outbound.reset(id, error)
}

pub(super) fn fresh<'d, R: crate::Role, F: rules::Policy, E: event::Evidence>(
    vacant: registry::raw::Vacant<'_>,
    opening: history::Peer<'_, R>,
    decoded: (Final<F, R>, Admission),
    slot: mem::raw::Vacant<'_, event::Event<'d, R, Selected<F>, F::Block, E>>,
    local: &config::Settings,
    peer: &config::Settings,
    boundary: Boundary,
    queued: bool,
    outbound: &mut outputs::Outbound<'d>,
    id: stream::Id,
) -> Result<(), conn::Error> {
    let open = |framing: block::Framing| {
        let (content, left) = complete::content(framing, Method::Other, boundary)?;
        Ok(vacant.insert(
            stream::Lifecycle::open_remote(boundary, framing.method(), content),
            peer.initial_window_size,
            local.initial_window_size,
            left,
            queued && matches!(boundary, Boundary::End),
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
                slot.insert((key, boundary, head).into());
            }
            (Final::Other(head, framing), Admission::Admitted) => {
                let key = match open(framing) {
                    Ok(key) => key,
                    Err(cause) => break 'open cause,
                };
                opening.commit();
                slot.insert((key, boundary, head).into());
            }
            (head, _) => {
                drop(head);
                break 'open numbers::ErrorCode::ProtocolError;
            }
        }
        return Ok(());
    };
    refuse(opening, outbound, id, cause)
}

pub(super) fn commit_push<'d, R: crate::Role, F: rules::Policy, E: event::Evidence>(
    stream: stream::Nonzero,
    promised: stream::Nonzero,
    assoc: registry::raw::Association,
    outbound: &mut outputs::Outbound<'d>,
    state: &mut state::State<R>,
    decoded: (Final<F, R>, Admission),
    slot: mem::raw::Vacant<'_, event::Event<'d, R, Selected<F>, F::Block, E>>,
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
    let (vacant, opening) = match registry::raw::Admission::new(
        &mut streams.store,
        &mut streams.send_wakes,
        seen,
        promised,
        limit,
    ) {
        registry::raw::Admission::Exhausted(id) => {
            drop(decoded);
            return Err(conn::Error::Admission(conn::Admission::IdentityExhausted(
                id,
            )));
        }
        registry::raw::Admission::Active(_) | registry::raw::Admission::Past(_) => {
            drop(decoded);
            return Err(conn::Error::Protocol(conn::Protocol::Peer {
                actual: target,
                last: seen.last_peer_id(),
                endpoint: Endpoint::of::<R>(),
            }));
        }
        registry::raw::Admission::Full(opening) => {
            let error = if matches!(
                &decoded,
                (Final::Initial(..) | Final::Other(..), Admission::Admitted)
            ) {
                numbers::ErrorCode::RefusedStream
            } else {
                numbers::ErrorCode::ProtocolError
            };
            drop(decoded);
            return refuse(opening, outbound, target, error);
        }
        registry::raw::Admission::Open(vacant, opening) if !goaway => (vacant, opening),
        registry::raw::Admission::Open(_, opening) => {
            drop(decoded);
            return refuse(opening, outbound, target, numbers::ErrorCode::RefusedStream);
        }
    };
    let (head, framing) = match decoded {
        (Final::Initial(head, framing), Admission::Admitted) => (head.discard_control(), framing),
        (Final::Other(head, framing), Admission::Admitted) => (head, framing),
        (head, _) => {
            drop(head);
            return refuse(opening, outbound, target, numbers::ErrorCode::ProtocolError);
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
