use dope::core::driver::schedule::ready::wake::table;
use sark_core::manifold::stream::{Boundary, Section};

use crate::client::receive::Response;
use crate::client::receive::assemble::{Admission, Assembler, Pending, unknown_event};
use crate::{
    client::{Connection, state::calls},
    protocol::{
        response,
        section::{self, Valid},
    },
};

pub(super) fn ingest<'d, const TRAILING: bool>(
    input: &mut Assembler<'d>,
    grant: Admission<'_, 'd>,
    conn: &mut Connection<'d>,
    waiters: &table::Table<'d>,
    fields: section::Owner,
    boundary: Boundary,
) -> Result<bool, crate::Status> {
    let Admission {
        mut entry,
        requests,
        ready,
    } = grant;
    let stream = entry.key();
    let response = entry
        .get_mut()
        .response
        .as_mut()
        .ok_or_else(unknown_event)?;
    let mode = response.target.mode();
    if !ready
        && (TRAILING || mode == calls::ResponseMode::Streaming || matches!(boundary, Boundary::End))
    {
        input.pending = Some(if TRAILING {
            Pending::Trailers { stream, fields }
        } else {
            Pending::Head {
                stream,
                fields,
                boundary,
            }
        });
        return Ok(true);
    }
    if TRAILING || matches!(boundary, Boundary::End) {
        let (section, http) = if TRAILING {
            (Section::Trailing, response.http_status)
        } else {
            (Section::Initial, None)
        };
        match crate::Status::from_owner(fields, section, http) {
            Ok(status) => input.complete(entry, waiters, status)?,
            Err(status) => input.reject(entry, requests, conn, waiters, status)?,
        }
        return Ok(false);
    }
    let head = match response::Head::from_owner(fields) {
        Ok(head) => head,
        Err(status) if !ready => {
            input.pending = Some(Pending::Reset { stream, status });
            return Ok(true);
        }
        Err(status) => {
            input.reject(entry, requests, conn, waiters, status)?;
            return Ok(false);
        }
    };
    let status = Valid::http(&head);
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
