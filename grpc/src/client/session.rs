use sark_h2::conn::outputs::transfer::Prepared;
use std::{iter, task};

use dope::core::driver::schedule::ready::wake::table;
use dope::{core::driver::route::Identity, manifold::client::app::request};
use o3::{
    alloc,
    buffer::{pool, storage::Shared},
    depot,
};
use sark_core::manifold::{client::io::Reject, schedule, stream::Boundary};
use sark_h2::{conn, frame::numbers::ErrorCode, stream};

use crate::client::{
    Connection, Requests,
    manifold::Error,
    receive::assemble::{Assembler, End, sealed::ingest},
    state::{calls, plan, ticket::Ticket},
};
use crate::{
    metadata,
    protocol::request::{Fields, Scheme},
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Create {
    Connection(conn::Build),
    CallDomain(alloc::Error),
    CallRequests(alloc::Error),
    Output(alloc::Exhausted),
}

pub(in crate::client) enum Flush {
    Written,
    Exhausted,
    Saturated,
    Empty,
}

pub(in crate::client) struct State<'d> {
    pub(in crate::client) scheme: Scheme,
    pub(in crate::client) connection: Connection<'d>,
    pub(in crate::client) calls: calls::Store<'d>,
    pub(in crate::client) egress: pool::Pool,
}

impl<'d> State<'d> {
    pub(in crate::client) fn flush<ID: Identity>(
        &mut self,
        input: &mut Assembler<'d>,
        prefix: pool::Cursor,
        requests: &mut Requests<'_, '_, 'd, ID>,
        waiters: &table::Table<'d>,
    ) -> Result<Flush, Error> {
        let before = self.connection.protocol().queued();
        {
            let prepared = match Prepared::try_new(self.connection.egress(), prefix) {
                Ok(prepared) => prepared,
                Err(Reject::Empty(_)) => return Ok(Flush::Empty),
                Err(Reject::Failed { cause, prefix: _ }) => {
                    return Err(Error::Prepare(cause));
                }
            };
            match prepared.try_submit(requests).map_err(Error::Payload)? {
                Ok(()) => {}
                Err(request::Refusal::Exhausted) => return Ok(Flush::Exhausted),
                Err(request::Refusal::Saturated) => return Ok(Flush::Saturated),
                Err(request::Refusal::Rejected(cause)) => return Err(Error::Reserve(cause)),
            }
        }
        self.drive(input, before, waiters)?;
        Ok(Flush::Written)
    }

    pub(in crate::client) fn try_plan(
        plan: plan::Plan,
        conn: Connection<'d>,
    ) -> Result<Self, Create> {
        let limits = plan.limits;
        Ok(Self {
            scheme: plan.scheme,
            connection: conn,
            calls: calls::Store {
                records: schedule::Runtime::try_bounded(plan.calls, plan.calls.capacity())
                    .map_err(Create::CallDomain)?,
                requests: depot::raw::Arena::try_new(limits.output().owner_count().get())
                    .map_err(Create::CallRequests)?,
                max_message_len: limits.bytes(),
            },
            egress: pool::Pool::try_from(limits.layout()).map_err(Create::Output)?,
        })
    }

    pub(in crate::client) fn start_reply<T>(
        &mut self,
        input: &mut Assembler<'d>,
        path: &[u8],
        peer: Option<&[u8]>,
        metadata: &metadata::Metadata,
    ) -> Result<(stream::Key, T), crate::Status>
    where
        T: Ticket<'d>,
    {
        let state = &mut *self;
        if !matches!(input.end, End::Open) {
            return Err(crate::Status::new(
                crate::Code::Unavailable,
                crate::Reason::ConnectionDraining,
            ));
        }
        let headers = Fields::new(path, peer, metadata)?.with_scheme(state.scheme);
        let (claim, target) = T::reserve(&mut input.claims)?;
        let stream = match state
            .connection
            .egress()
            .request_key(headers, Boundary::More)
        {
            Ok(stream) => stream,
            Err(error) => {
                input.claims.release(target, &mut input.fault);
                return Err(crate::Status::from(error));
            }
        };
        if let Err(error) = state.calls.insert(stream, target) {
            let reset = state
                .connection
                .egress()
                .try_cancel(stream, ErrorCode::RefusedStream);
            input.claims.release(target, &mut input.fault);
            return Err(crate::Status::insert(error, reset));
        }
        Ok((stream, claim))
    }

    pub(in crate::client) fn drive(
        &mut self,
        input: &mut Assembler<'d>,
        before: usize,
        waiters: &table::Table<'d>,
    ) -> Result<schedule::Report, crate::Status> {
        let egress = if self.connection.protocol().queued() < before {
            schedule::Egress::Released
        } else {
            schedule::Egress::Unchanged
        };
        self.calls
            .drive(&mut self.connection, egress, input, waiters)
    }

    pub(in crate::client) fn cancel(
        &mut self,
        input: &mut Assembler<'d>,
        stream: stream::Key,
        waiters: &table::Table<'d>,
    ) -> Option<calls::Target> {
        input.discard(stream);
        let entry = self.calls.records.entry(stream)?.into_inner();
        input.cancel(entry, &self.calls.requests, &mut self.connection, waiters)
    }

    pub(in crate::client) fn send(
        &mut self,
        input: &mut Assembler<'d>,
        stream: stream::Key,
        payload: Shared,
        boundary: Boundary,
        waiters: &table::Table<'d>,
    ) -> Result<(), crate::Status> {
        if let Err(status) = self.calls.send(
            &mut self.connection,
            input,
            stream,
            payload,
            boundary,
            waiters,
        ) {
            let _ = self.cancel(input, stream, waiters);
            return Err(status);
        }
        Ok(())
    }

    pub(in crate::client) fn finish(
        &mut self,
        input: &mut Assembler<'d>,
        stream: stream::Key,
        waiters: &table::Table<'d>,
    ) -> Result<(), crate::Status> {
        let result = self.calls.end(&mut self.connection, input, stream, waiters);
        if result.is_err() {
            self.cancel(input, stream, waiters);
        }
        result
    }

    pub(in crate::client) fn has_pending(&self, input: &Assembler<'d>) -> bool {
        input.pending.is_some() || self.connection.has_event() || self.connection.is_blocked()
    }

    pub(in crate::client) fn refill(
        &mut self,
        input: &mut Assembler<'d>,
        waiters: &table::Table<'d>,
    ) {
        if input.fault.has_error() {
            return;
        }
        if self.has_pending(input)
            && let Err(status) = ingest(self, input, &mut iter::empty(), waiters)
        {
            input.fault.store(status);
        }
    }

    pub(in crate::client) fn reserve<D: crate::Codec>(
        &self,
        codec: &mut D,
        value: &D::Encode,
    ) -> task::Poll<Result<Shared, crate::Status>> {
        let Some(lease) = self.egress.acquire() else {
            return task::Poll::Pending;
        };
        task::Poll::Ready(codec.encode(value, lease))
    }
}
