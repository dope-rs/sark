use core::ops::ControlFlow;

use conn::{
    event, ingress,
    ingress::{header, headers},
    outputs, registry,
};
use ingress::events;
use registry::store;
use sark_core::{
    life::session,
    manifold::stream::{Boundary, Section},
};
use sark_http::{
    field::metadata::{
        block,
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
    Endpoint, conn,
    conn::machine::{self, decoder, ops::state},
    frame::{self, numbers},
    stream,
};

pub(super) mod chain;
pub(super) mod promise;

enum Opening<'s, 'h, R: crate::Role> {
    Open(store::Vacant<'s>, registry::Peer<'h, R>),
    Refuse(registry::Peer<'h, R>),
    Reset(numbers::ErrorCode),
}

/// Terminal disposition of one admitted header block.
///
/// Not `Copy`: the terminal arms must *move* the payload out of the admission flow so the
/// store borrow it holds ends before the removal mutates that same store.
enum Outcome<'a, 'd, P: rules::Policy, E: event::Evidence, R: crate::Role> {
    Done,
    Reset(
        stream::Key,
        numbers::ErrorCode,
        Option<header::Reset<'a, 'd, P, E, R>>,
    ),
}

fn rejected<'a, 'd, R, F, C, E, H>(
    key: stream::Key,
    record: &registry::Active,
    prepared: header::Prepared<'a, 'd, F, C, E, R, H>,
    error: numbers::ErrorCode,
    queued: bool,
) -> store::Action<Outcome<'a, 'd, F, E, R>>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage,
    E: event::Evidence,
{
    let notify = match crate::Endpoint::of::<R>() {
        Endpoint::Client => true,
        Endpoint::Server => matches!(record.section(), Section::Trailing),
    };
    let reset = if notify {
        Some(prepared.reject())
    } else {
        prepared.discard();
        None
    };
    store::Action::Reset(error, queued && notify, Outcome::Reset(key, error, reset))
}

fn content(
    framing: block::Framing,
    method: Method,
    boundary: Boundary,
) -> Result<(stream::Content, u64), numbers::ErrorCode> {
    let (content, remaining) = framing.content(method)?;
    let remaining = content.receive(remaining, 0, matches!(boundary, Boundary::End))?;
    Ok((content, remaining))
}

fn complete_typed<'a, 'd, R, F, C, E, T, const TRAILING: bool>(
    key: stream::Key,
    record: &mut registry::Active,
    prepared: header::Prepared<'a, 'd, F, C, E, R, Head<F, T>>,
    framing: block::Framing,
    boundary: Boundary,
    interim: bool,
    queued: bool,
) -> Result<store::Action<Outcome<'a, 'd, F, E, R>>, conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage,
    E: event::Evidence,
    event::Event<'d, R, Selected<F>, F::Block, E>: From<(stream::Key, Boundary, Head<F, T>)>,
{
    if matches!(prepared.validation(), header::Validation::Rejected(_))
        || interim && matches!(boundary, Boundary::End)
    {
        return Ok(rejected::<R, _, _, _, _>(
            key,
            record,
            prepared,
            numbers::ErrorCode::ProtocolError,
            queued,
        ));
    }
    let next = match record.state.recv(stream::Event::Headers { boundary }) {
        Ok(next) => next,
        Err(error @ stream::Error::Protocol { .. }) => {
            prepared.discard();
            return Err(conn::Error::Transition(key.id(), error));
        }
        Err(stream::Error::StreamClosed { .. }) => {
            return Ok(rejected::<R, _, _, _, _>(
                key,
                record,
                prepared,
                numbers::ErrorCode::StreamClosed,
                queued,
            ));
        }
    };
    let contents = if TRAILING {
        record
            .content
            .trailers(record.remaining)
            .map(|()| (record.content, record.remaining))
            .map_err(numbers::ErrorCode::from)
    } else if interim {
        Ok((record.content, record.remaining))
    } else {
        content(framing, record.method.unwrap_or(Method::Other), boundary)
    };
    let (content, remaining) = match contents {
        Ok(content) => content,
        Err(error) => {
            return Ok(rejected::<R, _, _, _, _>(
                key, record, prepared, error, queued,
            ));
        }
    };
    record.state = next;
    record.content = content;
    record.remaining = remaining;
    if matches!(crate::Endpoint::of::<R>(), Endpoint::Server) && !TRAILING {
        record.method = framing.method();
    }
    if !interim {
        record.complete_head();
    }
    if queued && matches!(boundary, Boundary::End) {
        unsafe { record.queue_end() };
    }
    prepared.commit(key, boundary);
    Ok(if next == stream::State::Closed {
        store::Action::Remove(Outcome::Done)
    } else {
        store::Action::Keep(Outcome::Done)
    })
}

fn complete<'a, 'd, R, F, C, E>(
    key: stream::Key,
    record: &mut registry::Active,
    prepared: header::Prepared<'a, 'd, F, C, E, R>,
    boundary: Boundary,
    queued: bool,
) -> Result<store::Action<Outcome<'a, 'd, F, E, R>>, conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage,
    E: event::Evidence,
{
    let header::Prepared {
        frame,
        event,
        head,
        validation,
    } = prepared;
    match head {
        Final::Initial(head, framing) => {
            let interim = block::Initial::informational(head.control());
            complete_typed::<R, _, _, _, _, false>(
                key,
                record,
                header::Prepared {
                    frame,
                    event,
                    head,
                    validation,
                },
                framing,
                boundary,
                interim,
                queued,
            )
        }
        Final::Other(head, framing) => complete_typed::<R, _, _, _, _, true>(
            key,
            record,
            header::Prepared {
                frame,
                event,
                head,
                validation,
            },
            framing,
            boundary,
            false,
            queued,
        ),
        Final::Rejected(head) => Ok(rejected::<R, _, _, _, _>(
            key,
            record,
            header::Prepared {
                frame,
                event,
                head,
                validation,
            },
            numbers::ErrorCode::ProtocolError,
            queued,
        )),
    }
}

fn refuse<'d, R, F, C, E, H>(
    prepared: header::Prepared<'_, 'd, F, C, E, R, H>,
    opening: registry::Peer<'_, R>,
    outbound: &mut outputs::Outbound<'d>,
    id: stream::Id,
    error: numbers::ErrorCode,
) -> Result<(), conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage,
    E: event::Evidence,
{
    prepared.discard();
    opening.commit();
    outbound.reset(id, error)
}

fn fresh_typed<'d, R, F, C, E, T>(
    vacant: store::Vacant<'_>,
    opening: registry::Peer<'_, R>,
    prepared: header::Prepared<'_, 'd, F, C, E, R, Head<F, T>>,
    framing: block::Framing,
    local: &conn::config::Settings,
    peer: &conn::config::Settings,
    boundary: Boundary,
    queued: bool,
    outbound: &mut outputs::Outbound<'d>,
    id: stream::Id,
) -> Result<(), conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage,
    E: event::Evidence,
    event::Event<'d, R, Selected<F>, F::Block, E>: From<(stream::Key, Boundary, Head<F, T>)>,
{
    let contents = match prepared.validation() {
        header::Validation::Valid => content(framing, Method::Other, boundary),
        header::Validation::Rejected(_) => Err(numbers::ErrorCode::ProtocolError),
    };
    let (content, remaining) = match contents {
        Ok(content) => content,
        Err(error) => return refuse(prepared, opening, outbound, id, error),
    };
    let key = vacant.insert(
        stream::Lifecycle::open_remote(boundary, framing.method(), content),
        peer.initial_window_size,
        local.initial_window_size,
        remaining,
        queued && matches!(boundary, Boundary::End),
    );
    opening.commit();
    prepared.commit(key, boundary);
    Ok(())
}

fn fresh<'d, R, F, C, E>(
    vacant: store::Vacant<'_>,
    opening: registry::Peer<'_, R>,
    prepared: header::Prepared<'_, 'd, F, C, E, R>,
    local: &conn::config::Settings,
    peer: &conn::config::Settings,
    boundary: Boundary,
    queued: bool,
    outbound: &mut outputs::Outbound<'d>,
    id: stream::Id,
) -> Result<(), conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage,
    E: event::Evidence,
{
    let header::Prepared {
        frame,
        event,
        head,
        validation,
    } = prepared;
    match head {
        Final::Initial(head, framing) => fresh_typed(
            vacant,
            opening,
            header::Prepared {
                frame,
                event,
                head,
                validation,
            },
            framing,
            local,
            peer,
            boundary,
            queued,
            outbound,
            id,
        ),
        Final::Other(head, framing) => fresh_typed(
            vacant,
            opening,
            header::Prepared {
                frame,
                event,
                head,
                validation,
            },
            framing,
            local,
            peer,
            boundary,
            queued,
            outbound,
            id,
        ),
        Final::Rejected(head) => refuse(
            header::Prepared {
                frame,
                event,
                head,
                validation,
            },
            opening,
            outbound,
            id,
            numbers::ErrorCode::ProtocolError,
        ),
    }
}

impl<'d, R, F, C, A, E> decoder::Decoder<'_, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    fn prepare<'a>(
        input: &'a mut header::Input<'_, '_, 'd, C>,
        events: &'a mut events::Events<'d, R, Selected<F>, F::Block, E>,
        headers: &mut headers::Blocks<F, R>,
        start: usize,
        len: usize,
        total: usize,
        section: Section,
    ) -> Result<header::Prepared<'a, 'd, F, C, E, R>, conn::Error> {
        headers.prepare::<C, A, E>(
            input,
            events,
            headers::Fragment {
                start,
                len,
                total,
                kind: header::kind(section),
            },
        )
    }

    /// Dispatches one admitted header block, releasing the admission borrow
    /// before a terminal outcome mutates the store.
    pub(in crate::conn::machine) fn handle(
        &mut self,
        stream: stream::Nonzero,
        mode: (Boundary, impl Into<frame::Block>),
        start: usize,
        len: usize,
        total: usize,
        borrowed: Option<(&[u8], &mut bool)>,
    ) -> Result<(), conn::Error> {
        let (boundary, chain) = mode;
        let chain = chain.into();
        let id = stream.get();
        let machine::Connection {
            ingress,
            egress,
            state,
            ..
        } = &mut *self.conn;
        let state::State {
            settings: state::Settings { local, peer },
            lifecycle: life,
            active_streams: active,
            stream_history: history,
            ..
        } = &mut *state;
        let ingress::Ingress {
            input,
            events,
            headers,
            ..
        } = ingress;
        let mut input = match borrowed {
            Some((bytes, consumed)) => header::Input::Borrowed { bytes, consumed },
            None => header::Input::Queued(input),
        };
        let limit = match local.max_concurrent_streams {
            Some(limit) => limit as usize,
            None => usize::MAX,
        };
        let outcome;
        'open: {
            let admitted = active.admit(history, stream, limit, |key, record| {
                let section = record.section();
                let action = if matches!((section, boundary), (Section::Trailing, Boundary::More)) {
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
                    headers.begin::<C, A>(
                        kind,
                        pending,
                        &mut input,
                        headers::Fragment {
                            start,
                            len,
                            total,
                            kind: header::kind(section),
                        },
                    )?;
                    return Ok(store::Action::Keep(Outcome::Done));
                }
                if let headers::Action::Reset(error) = action {
                    let vacancy = events.vacant()?;
                    headers.discard(
                        &mut input,
                        headers::Fragment {
                            start,
                            len,
                            total,
                            kind: header::kind(section),
                        },
                    )?;
                    let reset = events::Reset::new(vacancy, None);
                    return Ok(store::Action::Reset(
                        error,
                        life.keeps_events(),
                        Outcome::Reset(key, error, Some(reset)),
                    ));
                }
                let prepared =
                    Self::prepare(&mut input, events, headers, start, len, total, section)?;
                complete::<R, _, _, _>(key, record, prepared, boundary, life.keeps_events())
            })?;
            let flow = match admitted {
                store::Admission::Active(done) => ControlFlow::Break(done),
                store::Admission::Exhausted(id) => {
                    return Err(conn::Error::Admission(conn::Admission::IdentityExhausted(
                        id,
                    )));
                }
                store::Admission::Full(_) | store::Admission::Open(_, _)
                    if matches!(crate::Endpoint::of::<R>(), Endpoint::Client) =>
                {
                    return Err(conn::Error::Protocol(conn::Protocol::Idle(id)));
                }
                store::Admission::Past(registry::Past::Closed) => {
                    ControlFlow::Continue(Opening::Reset(numbers::ErrorCode::StreamClosed))
                }
                store::Admission::Past(registry::Past::Idle) => {
                    return Err(conn::Error::Protocol(conn::Protocol::Peer {
                        actual: id,
                        last: history.last_peer_id(),
                        endpoint: crate::Endpoint::of::<R>(),
                    }));
                }
                store::Admission::Full(opening) => ControlFlow::Continue(Opening::Refuse(opening)),
                store::Admission::Open(vacant, opening) => {
                    if life.is_goaway() {
                        ControlFlow::Continue(Opening::Refuse(opening))
                    } else {
                        ControlFlow::Continue(Opening::Open(vacant, opening))
                    }
                }
            };
            let opening = match flow {
                ControlFlow::Continue(opening) => opening,
                ControlFlow::Break(done) => {
                    outcome = done;
                    break 'open;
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
                headers.begin::<C, A>(
                    kind,
                    pending,
                    &mut input,
                    headers::Fragment {
                        start,
                        len,
                        total,
                        kind: block::Kind::Initial,
                    },
                )?;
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
                return Ok(());
            }
            let (vacant, opening) = match opening {
                Opening::Open(vacant, opening) => (vacant, opening),
                Opening::Refuse(opening) => {
                    headers.discard(
                        &mut input,
                        headers::Fragment {
                            start,
                            len,
                            total,
                            kind: block::Kind::Initial,
                        },
                    )?;
                    opening.commit();
                    egress
                        .outbound
                        .reset(id, numbers::ErrorCode::RefusedStream)?;
                    return Ok(());
                }
                Opening::Reset(error) => {
                    headers.discard(
                        &mut input,
                        headers::Fragment {
                            start,
                            len,
                            total,
                            kind: block::Kind::Initial,
                        },
                    )?;
                    egress.outbound.reset(id, error)?;
                    return Ok(());
                }
            };
            let prepared = Self::prepare(
                &mut input,
                events,
                headers,
                start,
                len,
                total,
                Section::Initial,
            )?;
            fresh(
                vacant,
                opening,
                prepared,
                local,
                peer,
                boundary,
                life.keeps_events(),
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
        Ok(())
    }
}
