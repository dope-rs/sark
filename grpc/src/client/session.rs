use std::{convert::Infallible, task};

use dope::core::driver::schedule::ready::wake::table;
use dope::{
    core::driver::route::Identity,
    manifold::{client::app::request, network::connection::egress::pair},
};
use o3::{
    alloc,
    base::Either,
    buffer::{pool, resident, segments, storage::Shared},
    depot,
    mem::Return as _,
};
use sark_core::manifold::{
    client::io::{Offer, Reject},
    schedule,
    stream::Boundary,
};
use sark_h2::{conn, frame::numbers::ErrorCode, stream};

use crate::client::{
    Connection,
    io::{Failure, Flush},
    receive,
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
    pub(in crate::client) ingress: receive::Assembler<'d>,
}

impl<'d> State<'d> {
    pub(in crate::client) fn flush<ID: Identity>(
        &mut self,
        prefix: pool::Cursor,
        requests: &mut request::Requests<
            '_,
            '_,
            'd,
            Either<pool::Cursor, pair::Source<segments::raw::Data<'d, (), Infallible>>>,
            ID,
        >,
        waiters: &table::Table<'d>,
    ) -> Result<Flush, Failure> {
        let before = self.connection.output().len();
        {
            let prepared = match self.connection.transfer().prepare(prefix) {
                Ok(prepared) => prepared,
                Err(Reject::Empty(_)) => return Ok(Flush::Empty),
                Err(Reject::Failed { cause, prefix: _ }) => {
                    return Err(Failure::Prepare(cause));
                }
            };
            match prepared.try_bind().map_err(Failure::Payload)? {
                Offer::Prefix(lease) => {
                    let (owner, value) = lease.into_parts();
                    match requests.admit_left(value) {
                        Ok(request::Admission::Ready(ready)) => {
                            owner.commit();
                            ready.push();
                        }
                        Err(value) => {
                            owner.return_item(value);
                            return Ok(Flush::Exhausted);
                        }
                        Ok(request::Admission::Saturated(value)) => {
                            owner.return_item(value);
                            return Ok(Flush::Saturated);
                        }
                        Ok(request::Admission::Rejected(rejected)) => {
                            let (value, cause) = rejected.into_parts();
                            owner.return_item(value);
                            return Err(Failure::Reserve(cause));
                        }
                    }
                }
                Offer::Body(lease) => {
                    let (owner, value) = lease.into_parts();
                    match requests.admit_right(value) {
                        Ok(request::Admission::Ready(ready)) => {
                            owner.commit();
                            ready.push();
                        }
                        Err(value) => {
                            owner.return_item(value);
                            return Ok(Flush::Exhausted);
                        }
                        Ok(request::Admission::Saturated(value)) => {
                            owner.return_item(value);
                            return Ok(Flush::Saturated);
                        }
                        Ok(request::Admission::Rejected(rejected)) => {
                            let (value, cause) = rejected.into_parts();
                            owner.return_item(value);
                            return Err(Failure::Reserve(cause));
                        }
                    }
                }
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
            ingress: receive::Assembler::try_new(limits).map_err(Create::Ingress)?,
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
            &mut self.ingress.claims,
            &mut self.ingress.fault,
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

    pub(in crate::client) fn ingest<I>(
        &mut self,
        source: &mut I,
        waiters: &table::Table<'d>,
    ) -> Result<(), crate::Status>
    where
        I: Iterator<Item = Shared<resident::State<'d>>>,
    {
        if let Some(error) = self.ingress.fault.take() {
            return Err(error.take().0);
        }
        if self.ingress.pending.is_some() {
            self.ingress
                .drive(&mut self.calls, &mut self.connection, Ok(()), waiters)?;
            if self.ingress.pending.is_some() {
                return Ok(());
            }
        }
        let result = self.connection.ingress().ingest_from(source);
        self.ingress
            .drive(&mut self.calls, &mut self.connection, result, waiters)
    }

    pub(in crate::client) fn resume(
        &mut self,
        waiters: &table::Table<'d>,
    ) -> Result<(), crate::Status> {
        if let Some(error) = self.ingress.fault.take() {
            return Err(error.take().0);
        }
        let result = self.connection.ingress().resume();
        self.ingress
            .drive(&mut self.calls, &mut self.connection, result, waiters)
    }

    pub(in crate::client) fn drive(
        &mut self,
        before: usize,
        waiters: &table::Table<'d>,
    ) -> Result<schedule::Report, crate::Status> {
        let egress = if self.connection.output().len() < before {
            schedule::Egress::Released
        } else {
            schedule::Egress::Unchanged
        };
        self.calls.drive(
            &mut self.connection,
            egress,
            &mut self.ingress.claims,
            &mut self.ingress.fault,
            waiters,
        )
    }

    pub(in crate::client) fn cancel(
        &mut self,
        stream: stream::Key,
        waiters: &table::Table<'d>,
    ) -> Option<calls::Target> {
        self.ingress.discard(stream);
        self.ingress
            .cancel(&mut self.calls, &mut self.connection, stream, waiters)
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
            &mut self.ingress.claims,
            &mut self.ingress.fault,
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
        let result = self.calls.end(
            &mut self.connection,
            &mut self.ingress.claims,
            &mut self.ingress.fault,
            stream,
            waiters,
        );
        if result.is_err() {
            self.cancel(stream, waiters);
        }
        result
    }

    pub(in crate::client) fn refill(&mut self, waiters: &table::Table<'d>) {
        if self.ingress.fault.has_error() {
            return;
        }
        if (self.ingress.pending.is_some() || self.connection.ingress().has_event())
            && let Err(status) =
                self.ingress
                    .drive(&mut self.calls, &mut self.connection, Ok(()), waiters)
        {
            self.ingress.fault.store(status);
            return;
        }
        if self.ingress.pending.is_none() && self.connection.ingress().is_blocked() {
            let result = self.connection.ingress().resume();
            if let Err(status) =
                self.ingress
                    .drive(&mut self.calls, &mut self.connection, result, waiters)
            {
                self.ingress.fault.store(status);
            }
        }
    }

    pub(in crate::client) fn poll<K: Ticket<'d, D>, D>(
        &mut self,
        key: K,
        waiters: &table::Table<'d>,
        call: &mut Option<(stream::Key, K)>,
        decoder: D,
    ) -> Result<receive::Progress<K::Output>, crate::Status> {
        let value = match key.take(
            &mut self.ingress.claims,
            &mut self.ingress.fault,
            call,
            decoder,
        )? {
            receive::Progress::Ready(value) => value,
            receive::Progress::Pending(index) => {
                if let Some(error) = self.ingress.fault.take() {
                    return Err(error.take().0);
                }
                return Ok(receive::Progress::Pending(index));
            }
        };
        self.refill(waiters);
        Ok(receive::Progress::Ready(value?))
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
