use sark_core::http::{
    field::metadata::{
        block,
        hpack::decode::Admission,
        section::{rules, state::decode::Final},
    },
    payload::response::Method,
};
use sark_core::manifold::stream::{Boundary, Section};

use crate::{
    Endpoint, conn,
    conn::{
        event,
        ingress::events,
        machine::ops::state,
        outputs,
        registry::{record::Active, states},
    },
    frame::numbers,
    stream,
};

/// Terminal disposition of one admitted header block.
///
/// Not `Copy`: the terminal arms must *move* the payload out of the admission flow so the
/// store borrow it holds ends before the removal mutates that same store.
pub(super) enum Outcome<'a, 'd, P: rules::Policy, E: event::Evidence, R: block::Initial> {
    Done,
    Reset(
        crate::Key,
        numbers::ErrorCode,
        Option<events::Reset<'a, 'd, P, E, R>>,
    ),
}

pub(super) fn finish<'d, F: rules::Policy, E: event::Evidence, R: block::Initial>(
    done: Outcome<'_, 'd, F, E, R>,
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'d>,
) -> Result<(), conn::Error> {
    match done {
        Outcome::Done => Ok(()),
        Outcome::Reset(key, error, notify) => state.finish_reset(egress, key, error, notify),
    }
}

pub(super) fn rejected<'a, 'd, R: block::Initial, F: rules::Policy, E: event::Evidence>(
    entry: states::Transition<'_>,
    slot: super::Slot<'a, 'd, R, F, E>,
    check: Option<event::Rejected>,
    error: numbers::ErrorCode,
    pending: &mut states::Pending,
) -> Outcome<'a, 'd, F, E, R> {
    let notify = match Endpoint::of::<R>() {
        Endpoint::Client => true,
        Endpoint::Server => matches!(entry.get().section(), Section::Trailing),
    };
    let queued = matches!(Endpoint::of::<R>(), Endpoint::Server) && notify;
    let (key, _) = entry.reset(error, pending, queued);
    let reset = if notify {
        Some(events::Reset::new(slot, check))
    } else {
        None
    };
    Outcome::Reset(key, error, reset)
}

pub(super) fn content(
    framing: block::Framing,
    method: Method,
    boundary: Boundary,
) -> Result<(block::Content, u64), numbers::ErrorCode> {
    let (content, left) = framing.content(method)?;
    let left = content.receive(left, 0, matches!(boundary, Boundary::End))?;
    Ok((content, left))
}

enum Failure {
    Reset(numbers::ErrorCode),
    Transition(stream::Error),
}

fn advance<R: block::Initial>(
    record: &mut Active,
    framing: block::Framing,
    control: Option<&R>,
    boundary: Boundary,
) -> Result<stream::State, Failure> {
    let interim = control.is_some_and(block::Initial::is_interim);
    if interim && matches!(boundary, Boundary::End) {
        return Err(Failure::Reset(numbers::ErrorCode::ProtocolError));
    }
    let next = record
        .state
        .recv(stream::Event::Headers { boundary })
        .map_err(|cause| match cause {
            stream::Error::Protocol { .. } => Failure::Transition(cause),
            stream::Error::StreamClosed { .. } => Failure::Reset(numbers::ErrorCode::StreamClosed),
        })?;
    let (content, left) = if control.is_none() {
        record
            .content
            .trailers(record.remaining)
            .map_err(|cause| Failure::Reset(cause.into()))?;
        (record.content, record.remaining)
    } else if interim {
        (record.content, record.remaining)
    } else {
        content(framing, record.method.unwrap_or(Method::Other), boundary)
            .map_err(Failure::Reset)?
    };
    record.state = next;
    record.content = content;
    record.remaining = left;
    if matches!(Endpoint::of::<R>(), Endpoint::Server) && control.is_some() {
        record.method = framing.method();
    }
    if !interim {
        record.finish_head();
    }
    if matches!(Endpoint::of::<R>(), Endpoint::Server) && matches!(boundary, Boundary::End) {
        record.queue_end();
    }
    Ok(next)
}

pub(super) fn complete<'a, 'd, R: block::Initial, F: rules::Policy, E: event::Evidence>(
    mut entry: states::Transition<'_>,
    decoded: (Final<F, R>, Admission),
    slot: super::Slot<'a, 'd, R, F, E>,
    boundary: Boundary,
    pending: &mut states::Pending,
) -> Result<Outcome<'a, 'd, F, E, R>, conn::Error> {
    let (key, record) = entry.parts();
    let cause = 'apply: {
        let next = match decoded {
            (Final::Initial(fields, framing), Admission::Admitted) => {
                let next = match advance(record, framing, Some(fields.control()), boundary) {
                    Ok(next) => next,
                    Err(cause) => break 'apply cause,
                };
                slot.insert(event::Event::Head {
                    stream_id: key,
                    head: fields,
                    boundary,
                });
                next
            }
            (Final::Other(fields, framing), Admission::Admitted) => {
                let next = match advance::<R>(record, framing, None, boundary) {
                    Ok(next) => next,
                    Err(cause) => break 'apply cause,
                };
                slot.insert(event::Event::Trailers {
                    stream_id: key,
                    head: fields,
                    boundary,
                });
                next
            }
            (fields, admit) => {
                let (sealed, finished) = match &fields {
                    Final::Rejected(rejected) => rejected.validation(),
                    _ => (block::Validation::Valid, block::Validation::Valid),
                };
                drop(fields);
                let check = Some(event::Rejected {
                    admit,
                    sealed,
                    finished,
                });
                return Ok(rejected::<R, F, E>(
                    entry,
                    slot,
                    check,
                    numbers::ErrorCode::ProtocolError,
                    pending,
                ));
            }
        };
        if next == stream::State::Closed {
            entry.remove(false);
        }
        return Ok(Outcome::Done);
    };
    match cause {
        Failure::Transition(cause) => Err(conn::Error::Transition(key.id(), cause)),
        Failure::Reset(code) => Ok(rejected::<R, F, E>(entry, slot, None, code, pending)),
    }
}
