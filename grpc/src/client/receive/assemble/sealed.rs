use std::{mem::size_of, ptr, task::Poll};

use dope::core::driver::schedule::ready::wake::table;
use o3::{
    buffer::{resident, segments, storage::Shared},
    depot::capacity,
};
use sark_core::manifold::{
    client::event::{Classify as _, Error::Blocked, Shutdown},
    schedule,
    stream::Boundary,
};
use sark_h2::{
    conn::event::{self, Event},
    frame::numbers::ErrorCode,
    stream,
};

use crate::{
    Reason,
    client::{
        receive::{
            Response,
            assemble::{Assembler, Failure, Pending, head, unknown_event},
            budget,
        },
        session,
        state::calls,
    },
    message,
};

#[repr(u8)]
enum Drain {
    Idle,
    Progress,
    Blocked,
}

const _: () = assert!(size_of::<Drain>() == size_of::<u8>());

pub(in crate::client) fn ingest<'d, I>(
    state: &mut session::State<'d>,
    source: &mut I,
    waiters: &table::Table<'d>,
) -> Result<Poll<()>, crate::Status>
where
    I: Iterator<Item = Shared<resident::State<'d>>>,
{
    let session::State {
        ingress: input,
        calls,
        connection: conn,
        ..
    } = state;
    if let Some(error) = input.fault.take() {
        return Err(error.take().0);
    }
    let mut drain = Drain::Idle;
    let mut result = match input.pending.take() {
        None => conn.ingress().ingest_from(source),
        Some(pending) => {
            let blocked = match pending {
                Pending::Head {
                    stream,
                    fields,
                    boundary,
                } => {
                    let grant = input.admission(calls, stream, Reason::EventUnknown)?;
                    head::ingest::<false>(input, grant, conn, waiters, fields, boundary)
                }
                Pending::Trailers { stream, fields } => {
                    match deframe(input, calls, waiters, (stream, Boundary::More), []) {
                        Ok(Poll::Pending) => {
                            input.pending = Some(Pending::Trailers { stream, fields });
                            Ok(true)
                        }
                        Ok(Poll::Ready(())) => {
                            let grant = input.admission(calls, stream, Reason::EventUnknown)?;
                            head::ingest::<true>(input, grant, conn, waiters, fields, Boundary::End)
                        }
                        Err(error) => error.finish(input, calls, conn, waiters, stream),
                    }
                }
                Pending::Data {
                    stream,
                    mut data,
                    boundary,
                } => match deframe(input, calls, waiters, (stream, boundary), [&mut data]) {
                    Ok(Poll::Pending) => {
                        input.pending = Some(Pending::Data {
                            stream,
                            data,
                            boundary,
                        });
                        Ok(true)
                    }
                    Ok(Poll::Ready(())) => Ok(false),
                    Err(error) => error.finish(input, calls, conn, waiters, stream),
                },
                Pending::Reset { stream, status } => {
                    let grant = input.admission(calls, stream, Reason::ResetUnknown)?;
                    input.reset(grant, conn, waiters, status)
                }
                Pending::GoAway {
                    boundary,
                    shutdown,
                    next,
                } => input.goaway(calls, conn, waiters, boundary, shutdown, next),
            }?;
            if blocked {
                drain = Drain::Blocked;
            }
            Ok(Poll::Ready(()))
        }
    };
    loop {
        loop {
            let waiting = matches!(drain, Drain::Blocked);
            if waiting && result.is_err() {
                break;
            }
            let Some(mut event) = conn.next_event() else {
                if matches!(result, Ok(Poll::Ready(()))) {
                    result = conn.ingress().ingest_from(source);
                    if !waiting {
                        drain = Drain::Idle;
                    }
                    continue;
                }
                break;
            };
            let front = if waiting {
                let Some(stream) = input.pending.as_ref().and_then(Pending::stream) else {
                    break;
                };
                Some(stream)
            } else {
                None
            };
            // SAFETY: This exclusive H2 event is retired before connection reentry. Move only
            // the active payload, including the debug lease held across GOAWAY.
            let blocked = match unsafe { event.get_mut() } {
                Event::Head {
                    stream_id: stream,
                    head,
                    boundary,
                } => {
                    let (stream, boundary) = (*stream, *boundary);
                    if front == Some(stream) {
                        break;
                    }
                    let grant = input.admission(calls, stream, Reason::EventUnknown)?;
                    if waiting && !grant.ready {
                        break;
                    }
                    let head = unsafe { ptr::read(head) };
                    let conn = unsafe { event.finish::<false>(None) };
                    let (fields, select, _) = head.into_parts();
                    let () = select.into_inner();
                    head::ingest::<false>(input, grant, conn, waiters, fields, boundary)?
                }
                Event::Trailers {
                    stream_id: stream,
                    head,
                    boundary,
                } => {
                    let (stream, boundary) = (*stream, *boundary);
                    if matches!(boundary, Boundary::More) {
                        return Err(crate::Status::new(
                            crate::Code::Internal,
                            Reason::TrailersWithoutEnd,
                        ));
                    }
                    let grant = if front == Some(stream) {
                        if !matches!(&input.pending, Some(Pending::Data { data, boundary: Boundary::More, .. }) if data.is_empty())
                        {
                            break;
                        }
                        None
                    } else {
                        let grant = input.admission(calls, stream, Reason::EventUnknown)?;
                        if waiting && !grant.ready {
                            break;
                        }
                        Some(grant)
                    };
                    let head = unsafe { ptr::read(head) };
                    let conn = unsafe { event.finish::<false>(None) };
                    let (fields, select, ()) = head.into_parts();
                    let () = select.into_inner();
                    let Some(grant) = grant else {
                        input.pending = Some(Pending::Trailers { stream, fields });
                        continue;
                    };
                    head::ingest::<true>(input, grant, conn, waiters, fields, Boundary::End)?
                }
                Event::Data {
                    stream_id: stream,
                    data,
                    boundary,
                } => {
                    let (stream, boundary) = (*stream, *boundary);
                    if front == Some(stream) {
                        if data.is_empty() && matches!(boundary, Boundary::More) {
                            event.discard();
                            continue;
                        }
                        break;
                    }
                    match deframe(input, calls, waiters, (stream, boundary), [data]) {
                        Ok(Poll::Pending) if waiting => break,
                        Ok(Poll::Pending) => {
                            let data = unsafe { ptr::read(data) };
                            let _conn = unsafe { event.finish::<false>(None) };
                            input.pending = Some(Pending::Data {
                                stream,
                                data,
                                boundary,
                            });
                            true
                        }
                        Ok(Poll::Ready(())) => {
                            event.discard();
                            false
                        }
                        Err(error) => {
                            error.finish(input, calls, event.discard(), waiters, stream)?
                        }
                    }
                }
                Event::StreamReset {
                    stream_id: stream,
                    error,
                    ..
                } => {
                    let (stream, error) = (*stream, *error);
                    if front == Some(stream) {
                        break;
                    }
                    let grant = input.admission(calls, stream, Reason::ResetUnknown)?;
                    if waiting && !grant.ready {
                        break;
                    }
                    input.reset(
                        grant,
                        event.discard(),
                        waiters,
                        crate::Status::reset(error.reason()),
                    )?
                }
                Event::GoAway {
                    last_stream_id: last,
                    error,
                    debug,
                } => {
                    if waiting {
                        break;
                    }
                    let (last, error) = (*last, *error);
                    let debug = unsafe { ptr::read(debug) };
                    let conn = unsafe { event.finish::<false>(None) };
                    let blocked = input.goaway(
                        calls,
                        conn,
                        waiters,
                        last,
                        match error {
                            ErrorCode::NoError => Shutdown::Clean,
                            _ => Shutdown::Failed,
                        },
                        0,
                    );
                    drop(debug);
                    blocked?
                }
                _ => {
                    event.discard();
                    continue;
                }
            };
            drain = if waiting || blocked {
                Drain::Blocked
            } else {
                Drain::Progress
            };
        }
        if matches!(drain, Drain::Blocked) && result.is_ok() {
            result = if conn.has_event() {
                conn.ingress().controls(source)
            } else {
                Ok(Poll::Ready(()))
            };
        }
        calls.drive(conn, schedule::Egress::Unchanged, input, waiters)?;
        match (drain, result) {
            (Drain::Blocked, Ok(read)) => return Ok(read),
            (_, Ok(_)) => return Ok(Poll::Ready(())),
            (Drain::Blocked, Err(error)) if error.kind() == Blocked => {
                return Ok(Poll::Pending);
            }
            (Drain::Progress, Err(error)) if error.kind() == Blocked => {
                result = conn.ingress().ingest_from(source);
                drain = Drain::Idle;
            }
            (_, Err(error)) => return Err(crate::Status::from(error)),
        }
    }
}

enum Resource {
    Segments,
    Chains,
}

fn deframe<'d, const N: usize>(
    input: &mut Assembler<'d>,
    calls: &mut calls::Store<'d>,
    waiters: &table::Table<'d>,
    (stream, boundary): (stream::Key, Boundary),
    mut data: [&mut event::raw::DataPayload<'d>; N],
) -> Result<Poll<()>, Failure> {
    let mut entry = calls
        .records
        .entry(stream)
        .ok_or_else(unknown_event)?
        .into_inner();
    let response = entry
        .get_mut()
        .response
        .as_mut()
        .ok_or_else(unknown_event)?;
    let http = response.http_status;
    let discard = http.is_some() && !response.grpc;
    if discard && matches!(boundary, Boundary::More) {
        return Ok(Poll::Ready(()));
    }
    loop {
        if discard {
            break;
        }
        // SAFETY: the assembler and the native H2 connection own distinct pools.
        let next = unsafe {
            message::raw::next(
                &mut response.deframer,
                data.each_mut().map(|data| &mut **data),
                input.segments.get(),
            )
        };
        let Some(next) = next.transpose() else { break };
        if !input.claims.try_ready(response.target.mode())? {
            return Ok(Poll::Pending);
        }
        let message = match next {
            Ok(Ok(message)) => message,
            Ok(Err(reason)) => {
                return Err(Failure::Reject(crate::Status::new(
                    crate::Code::Internal,
                    reason,
                )));
            }
            Err(message::Error::Transfer(segments::Error::SegmentCapacity(cause))) => {
                return storage(input, calls, Resource::Segments, cause);
            }
            Err(message::Error::Transfer(segments::Error::ChainCapacity(cause))) => {
                return storage(input, calls, Resource::Chains, cause);
            }
            Err(
                error @ (message::Error::BadCompressionFlag(_)
                | message::Error::MessageTooLarge { .. }),
            ) => return Err(Failure::Reject(error.into())),
            Err(error) => return Err(Failure::Cancel(error.into())),
        };
        if response.target.mode() == calls::ResponseMode::Unary && response.message.is_some() {
            return Err(Failure::Reject(crate::Status::new(
                crate::Code::Unimplemented,
                Reason::UnaryResponseMany,
            )));
        }
        let charge = match input.claims.budget.admit(message.len()) {
            Ok(budget::Admit::Ready(charge)) => charge,
            Ok(budget::Admit::Blocked(status)) => {
                if input.pending.is_some() || input.claims.budget.can_release(calls.charges()) {
                    return Ok(Poll::Pending);
                }
                return Err(Failure::Reject(status));
            }
            Err(status) => return Err(Failure::Reject(status)),
        };
        let message = message.take();
        match response.target {
            calls::Target::Unary(_) => {
                response.message = Some(calls::Buffered {
                    frame: message,
                    charge,
                });
            }
            calls::Target::Streaming(key) => {
                if let Err(status) = input.claims.push_event(
                    key,
                    Ok(Response::Message { message }),
                    Some(charge),
                    waiters,
                    &mut input.fault,
                ) {
                    return Err(Failure::Cancel(status));
                }
            }
        }
        if data.first().is_none_or(|data| data.is_empty()) {
            break;
        }
    }
    if matches!(boundary, Boundary::End) {
        if !input.claims.try_ready(response.target.mode())? {
            return Ok(Poll::Pending);
        }
        if let Some(status) = http {
            input.complete(entry, waiters, crate::Status::from(status))?;
            return Ok(Poll::Ready(()));
        }
        return Err(Failure::Cancel(crate::Status::new(
            crate::Code::Internal,
            Reason::StatusMissing,
        )));
    }
    Ok(Poll::Ready(()))
}

/// Transfer shortages precede mutation of this destination pool.
fn storage(
    input: &Assembler<'_>,
    calls: &calls::Store<'_>,
    resource: Resource,
    cause: capacity::Shortage,
) -> Result<Poll<()>, Failure> {
    let mut used = segments::Plan {
        segments: 0,
        chains: 0,
    };
    if input.pending.is_none() {
        for response in calls.responses() {
            let actual = response.deframer.usage();
            used.segments += actual.segments;
            used.chains += actual.chains;
            if let Some(held) = &response.message {
                let actual = held.frame.usage();
                used.segments += actual.segments;
                used.chains += actual.chains;
            }
        }
    }
    let cap = input.segments.get().capacity();
    let (room, error) = match resource {
        Resource::Segments => (
            cap.segments - used.segments,
            segments::Error::SegmentCapacity(cause),
        ),
        Resource::Chains => (
            cap.chains - used.chains,
            segments::Error::ChainCapacity(cause),
        ),
    };
    if cause.requested.get() <= room {
        return Ok(Poll::Pending);
    }
    Err(Failure::Reject(message::Error::Transfer(error).into()))
}
