use dope::core::driver::schedule::ready::wake::table;
use sark_core::manifold::stream::{Boundary, Section};
use sark_h2::stream;

use crate::client::receive::Response;
use crate::client::receive::assemble::{Assembler, Pending};
use crate::{
    Reason,
    client::{Connection, state::calls},
    protocol::{response, section},
};

pub(super) fn trailers<'d>(
    input: &mut Assembler<'d>,
    calls: &mut calls::Store<'d>,
    conn: &mut Connection<'d>,
    waiters: &table::Table<'d>,
    stream: stream::Key,
    fields: section::Owner,
) -> Result<bool, crate::Status> {
    let response = calls
        .records
        .get(stream)
        .and_then(|record| record.response.as_ref())
        .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::EventUnknown))?;
    let mode = response.target.mode();
    let http = response.http_status;
    if !input.claims.try_ready(mode)? {
        input.pending = Some(Pending::Trailers { stream, fields });
        return Ok(true);
    }
    let status = match crate::Status::from_owner(fields, Section::Trailing, http) {
        Ok(status) => status,
        Err(status) => return input.reset(calls, conn, waiters, stream, status),
    };
    input.complete(calls, waiters, stream, status)?;
    Ok(false)
}

pub(super) fn ingest<'d>(
    input: &mut Assembler<'d>,
    calls: &mut calls::Store<'d>,
    conn: &mut Connection<'d>,
    waiters: &table::Table<'d>,
    stream: stream::Key,
    fields: section::Owner,
    boundary: Boundary,
) -> Result<bool, crate::Status> {
    let response = calls
        .response_mut(stream)
        .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::EventUnknown))?;
    let mode = response.target.mode();
    if !input.claims.try_ready(mode)?
        && (mode == calls::ResponseMode::Streaming || matches!(boundary, Boundary::End))
    {
        input.pending = Some(Pending::Head {
            stream,
            fields,
            boundary,
        });
        return Ok(true);
    }
    if matches!(boundary, Boundary::End) {
        let status = match crate::Status::from_owner(fields, Section::Initial, None) {
            Ok(status) => status,
            Err(status) => return input.reset(calls, conn, waiters, stream, status),
        };
        input.complete(calls, waiters, stream, status)?;
        return Ok(false);
    }
    let head = match response::Head::from_owner(fields) {
        Ok(head) => head,
        Err(status) => return input.reset(calls, conn, waiters, stream, status),
    };
    let status = head.http_status();
    if status.is_info() {
        return Ok(false);
    }
    response.http_status = Some(status);
    response.grpc = head.is_grpc();
    let metadata = head.into_inner();
    match response.target {
        calls::Target::Unary(_) => {
            response.metadata = metadata;
        }
        calls::Target::Streaming(target) => {
            input.claims.push_event(
                target,
                Ok(Response::Headers { metadata }),
                None,
                waiters,
                &mut input.fault,
            )?;
        }
    }
    Ok(false)
}
