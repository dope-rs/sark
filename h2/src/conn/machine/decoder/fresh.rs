use o3::depot::capacity::Count;
use sark_core::http::{
    field::metadata::{
        block,
        hpack::decode::Admission,
        section::{rules, state::decode::Final},
    },
    payload::response::Method,
};
use sark_core::manifold::stream::Boundary;

use crate::{
    Endpoint, conn,
    conn::{
        config, event,
        machine::ops::state,
        outputs,
        registry::{self, states},
    },
    frame::numbers,
    stream,
};

use crate::conn::machine::decoder::complete;

pub(super) fn open<'d, R: block::Initial, F: rules::Policy, E: event::Evidence>(
    vacant: registry::Vacant<'_, R>,
    decoded: (Final<F, R>, Admission),
    settings: (&config::Settings, &config::Settings<Count>),
    boundary: Boundary,
    slot: super::Slot<'_, 'd, R, F, E>,
) -> Result<(), numbers::ErrorCode> {
    match decoded {
        (Final::Initial(head, framing), Admission::Admitted) => {
            slot.insert(event::Event::Head {
                stream_id: start(vacant, framing, settings, boundary)?,
                head,
                boundary,
            });
        }
        (Final::Other(head, framing), Admission::Admitted) => {
            slot.insert(event::Event::Trailers {
                stream_id: start(vacant, framing, settings, boundary)?,
                head,
                boundary,
            });
        }
        _ => return Err(numbers::ErrorCode::ProtocolError),
    }
    Ok(())
}

fn start<R: block::Initial>(
    vacant: registry::Vacant<'_, R>,
    framing: block::Framing,
    (peer, local): (&config::Settings, &config::Settings<Count>),
    boundary: Boundary,
) -> Result<crate::Key, numbers::ErrorCode> {
    let (content, left) = complete::content(framing, Method::Other, boundary)?;
    Ok(vacant.insert(
        stream::Lifecycle::open_remote(boundary, framing.method(), content),
        peer.initial_window_size,
        local.initial_window_size,
        left,
        matches!(boundary, Boundary::End),
    ))
}

pub(super) fn commit_push<'d, R: block::Initial, F: rules::Policy, E: event::Evidence>(
    stream: stream::Nonzero,
    promised: stream::Nonzero,
    _: states::Association,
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
    let id = stream.get();
    let target = promised.get();
    let (vacant, opening) = match registry::Admission::new(
        &mut streams.store,
        seen,
        promised,
        local.max_concurrent_streams.get(),
    ) {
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
        (Final::Initial(head, framing), Admission::Admitted) => (head.drop_control(), framing),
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
