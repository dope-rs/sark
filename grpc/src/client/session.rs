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
    io::{Failure, Flush},
    receive::assemble::{Assembler, sealed::ingest},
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
    Ingress(alloc::Error),
}

pub(in crate::client) struct State<'d> {
    pub(in crate::client) scheme: Scheme,
    pub(in crate::client) connection: Connection<'d>,
    pub(in crate::client) calls: calls::Store<'d>,
    pub(in crate::client) egress: pool::Pool,
    pub(in crate::client) ingress: Assembler<'d>,
}

impl<'d> State<'d> {
    pub(in crate::client) fn flush<ID: Identity>(
        &mut self,
        prefix: pool::Cursor,
        requests: &mut Requests<'_, '_, 'd, ID>,
        waiters: &table::Table<'d>,
    ) -> Result<Flush, Failure> {
        let before = self.connection.queued();
        {
            let prepared = match self.connection.transfer().prepare(prefix) {
                Ok(prepared) => prepared,
                Err(Reject::Empty(_)) => return Ok(Flush::Empty),
                Err(Reject::Failed { cause, prefix: _ }) => {
                    return Err(Failure::Prepare(cause));
                }
            };
            match prepared.try_submit(requests).map_err(Failure::Payload)? {
                Ok(()) => {}
                Err(request::Refusal::Exhausted) => return Ok(Flush::Exhausted),
                Err(request::Refusal::Saturated) => return Ok(Flush::Saturated),
                Err(request::Refusal::Rejected(cause)) => return Err(Failure::Reserve(cause)),
            }
        }
        self.drive(before, waiters).map_err(Failure::Drive)?;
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
                records: schedule::Runtime::try_bounded(limits.call_count(), limits.call_count())
                    .map_err(Create::CallDomain)?,
                requests: depot::raw::Arena::try_new(limits.output().owner_count().get())
                    .map_err(Create::CallRequests)?,
                max_message_len: limits.bytes(),
            },
            egress: pool::Pool::try_from(limits.layout()).map_err(Create::Output)?,
            ingress: Assembler::try_new(limits).map_err(Create::Ingress)?,
        })
    }

    pub(in crate::client) fn start_reply<T>(
        &mut self,
        path: &[u8],
        peer: Option<&[u8]>,
        metadata: &metadata::Metadata,
    ) -> Result<(stream::Key, T), crate::Status>
    where
        T: Ticket<'d>,
    {
        let state = &mut *self;
        if state.ingress.closed {
            return Err(crate::Status::new(
                crate::Code::Unavailable,
                crate::Reason::ConnectionDraining,
            ));
        }
        let headers = Fields::new(path, peer, metadata)?.with_scheme(state.scheme);
        let (claim, target) = T::reserve(&mut state.ingress.claims)?;
        let stream = match state
            .connection
            .streams()
            .headers()
            .request_key(headers, Boundary::More)
        {
            Ok(stream) => stream,
            Err(error) => {
                state
                    .ingress
                    .claims
                    .release(target, &mut state.ingress.fault);
                return Err(crate::Status::from(error));
            }
        };
        if let Err(error) = state.calls.insert(stream, target) {
            let reset = state
                .connection
                .streams()
                .try_cancel(stream, ErrorCode::RefusedStream);
            state
                .ingress
                .claims
                .release(target, &mut state.ingress.fault);
            return Err(crate::Status::insert(error, reset));
        }
        Ok((stream, claim))
    }

    pub(in crate::client) fn start_single<T, D: crate::Codec>(
        &mut self,
        path: &[u8],
        peer: Option<&[u8]>,
        metadata: &metadata::Metadata,
        codec: &mut D,
        message: &D::Encode,
        waiters: &table::Table<'d>,
    ) -> task::Poll<Result<(stream::Key, T), crate::Status>>
    where
        T: Ticket<'d>,
    {
        let payload = match self.reserve(codec, message)? {
            task::Poll::Ready(payload) => payload,
            task::Poll::Pending => return task::Poll::Pending,
        };
        let call = self.start_reply::<T>(path, peer, metadata)?;
        if let Err(status) = self.calls.send(
            &mut self.connection,
            &mut self.ingress,
            call.0,
            payload,
            Boundary::End,
            waiters,
        ) {
            let _ = self.cancel(call.0, waiters);
            return task::Poll::Ready(Err(status));
        }
        task::Poll::Ready(Ok(call))
    }

    pub(in crate::client) fn drive(
        &mut self,
        before: usize,
        waiters: &table::Table<'d>,
    ) -> Result<schedule::Report, crate::Status> {
        let egress = if self.connection.queued() < before {
            schedule::Egress::Released
        } else {
            schedule::Egress::Unchanged
        };
        self.calls
            .drive(&mut self.connection, egress, &mut self.ingress, waiters)
    }

    pub(in crate::client) fn cancel(
        &mut self,
        stream: stream::Key,
        waiters: &table::Table<'d>,
    ) -> Option<calls::Target> {
        self.ingress.discard(stream);
        let entry = self.calls.records.entry(stream)?.into_inner();
        self.ingress
            .cancel(entry, &self.calls.requests, &mut self.connection, waiters)
    }

    pub(in crate::client) fn send<D: crate::Codec>(
        &mut self,
        stream: stream::Key,
        codec: &mut D,
        message: &D::Encode,
        waiters: &table::Table<'d>,
    ) -> task::Poll<Result<(), crate::Status>> {
        let payload = match self.reserve(codec, message)? {
            task::Poll::Ready(payload) => payload,
            task::Poll::Pending => return task::Poll::Pending,
        };
        if let Err(status) = self.calls.send(
            &mut self.connection,
            &mut self.ingress,
            stream,
            payload,
            Boundary::More,
            waiters,
        ) {
            let _ = self.cancel(stream, waiters);
            return task::Poll::Ready(Err(status));
        }
        task::Poll::Ready(Ok(()))
    }

    pub(in crate::client) fn finish(
        &mut self,
        stream: stream::Key,
        waiters: &table::Table<'d>,
    ) -> Result<(), crate::Status> {
        let result = self
            .calls
            .end(&mut self.connection, &mut self.ingress, stream, waiters);
        if result.is_err() {
            self.cancel(stream, waiters);
        }
        result
    }

    pub(in crate::client) fn refill(&mut self, waiters: &table::Table<'d>) {
        if self.ingress.fault.has_error() {
            return;
        }
        if (self.ingress.pending.is_some()
            || self.connection.has_event()
            || self.connection.is_blocked())
            && let Err(status) = ingest(self, &mut iter::empty(), waiters)
        {
            self.ingress.fault.store(status);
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
