use dope::core::driver::schedule::ready::wake::table;
use o3::{buffer::segments, depot::capacity};
use sark_core::manifold::stream::Boundary;
use sark_h2::{conn::event, stream};

use crate::client::receive::assemble::{Assembler, Pending};
use crate::client::receive::{Response, budget};
use crate::{
    Reason,
    client::{Connection, state::calls},
    message,
};

enum Resource {
    Segments,
    Chains,
}

pub(super) fn ingest<'d>(
    input: &mut Assembler<'d>,
    calls: &mut calls::Store<'d>,
    conn: &mut Connection<'d>,
    waiters: &table::Table<'d>,
    stream: stream::Key,
    mut ready: Option<message::Frame<'d>>,
    mut data: event::raw::DataPayload<'d>,
    boundary: Boundary,
) -> Result<bool, crate::Status> {
    let blocked = 'data: {
        let response = calls
            .response_mut(stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::EventUnknown))?;
        let http = response.http_status;
        let discard = http.is_some() && !response.grpc;
        if discard && matches!(boundary, Boundary::More) {
            break 'data false;
        }
        loop {
            if !input.claims.try_ready(response.target.mode())? {
                break 'data true;
            }
            if discard {
                break;
            }
            let message = match ready.take() {
                Some(message) => message,
                None => match response.deframer.next(&mut data, input.segments.get()) {
                    Ok(Some(message)) => match message.into_plain() {
                        Ok(message) => message,
                        Err(reason) => {
                            input.fail(
                                calls,
                                conn,
                                waiters,
                                stream,
                                crate::Status::new(crate::Code::Internal, reason),
                            )?;
                            break 'data false;
                        }
                    },
                    Ok(None) => break,
                    Err(message::Error::Transfer(segments::Error::SegmentCapacity(cause))) => {
                        break 'data storage(
                            input,
                            calls,
                            conn,
                            waiters,
                            stream,
                            Resource::Segments,
                            cause,
                        )?;
                    }
                    Err(message::Error::Transfer(segments::Error::ChainCapacity(cause))) => {
                        break 'data storage(
                            input,
                            calls,
                            conn,
                            waiters,
                            stream,
                            Resource::Chains,
                            cause,
                        )?;
                    }
                    Err(
                        error @ (message::Error::BadCompressionFlag(_)
                        | message::Error::MessageTooLarge { .. }),
                    ) => {
                        input.fail(calls, conn, waiters, stream, error.into())?;
                        break 'data false;
                    }
                    Err(status) => {
                        let status = crate::Status::from(status);
                        input.cancel(calls, conn, stream, waiters);
                        return Err(status);
                    }
                },
            };
            if response.target.mode() == calls::ResponseMode::Unary && response.message.is_some() {
                drop(message);
                input.fail(
                    calls,
                    conn,
                    waiters,
                    stream,
                    crate::Status::new(crate::Code::Unimplemented, Reason::UnaryResponseMany),
                )?;
                break 'data false;
            }
            let charge = match input.claims.budget.admit(message.len()) {
                Ok(budget::Admit::Ready(charge)) => charge,
                Ok(budget::Admit::Blocked(status)) => {
                    ready = Some(message);
                    if input.claims.budget.can_release(calls.charges()) {
                        break 'data true;
                    }
                    input.fail(calls, conn, waiters, stream, status)?;
                    break 'data false;
                }
                Err(status) => {
                    drop(message);
                    input.fail(calls, conn, waiters, stream, status)?;
                    break 'data false;
                }
            };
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
                        input.cancel(calls, conn, stream, waiters);
                        return Err(status);
                    }
                }
            }
            if data.is_empty() {
                break;
            }
        }
        if matches!(boundary, Boundary::End) {
            if !input.claims.try_ready(response.target.mode())? {
                break 'data true;
            }
            if let Some(status) = http {
                input.complete(calls, waiters, stream, crate::Status::from(status))?;
                break 'data false;
            }
            let record = calls
                .cancel(conn, stream)
                .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::DataUnknown))?;
            let _ = input
                .claims
                .cancel(record.response, waiters, &mut input.fault);
            return Err(crate::Status::new(
                crate::Code::Internal,
                Reason::StatusMissing,
            ));
        }
        false
    };
    if blocked {
        input.pending = Some(Pending::Data {
            stream,
            data,
            boundary,
            ready,
        });
    }
    Ok(blocked)
}

/// Transfer shortages precede mutation of this destination pool.
fn storage<'d>(
    input: &mut Assembler<'d>,
    calls: &mut calls::Store<'d>,
    conn: &mut Connection<'d>,
    waiters: &table::Table<'d>,
    stream: stream::Key,
    resource: Resource,
    cause: capacity::Shortage,
) -> Result<bool, crate::Status> {
    let mut used = segments::Plan {
        segments: 0,
        chains: 0,
    };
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
        return Ok(true);
    }
    input.fail(
        calls,
        conn,
        waiters,
        stream,
        message::Error::Transfer(error).into(),
    )?;
    Ok(false)
}
