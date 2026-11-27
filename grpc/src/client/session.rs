use o3::base::Either;
use std::marker;

use dope::{
    core::driver::route::Identity,
    manifold::{client::app::request, network::connection::egress::pair},
};
use io::{Failure, Flush};
use o3::{
    alloc,
    buffer::{pool, resident, storage},
    mem::Return as _,
};
use receive::policies;
use sark_core::manifold::{schedule, stream::Boundary};
use sark_core::{life::session::Storage, manifold::client::io::{self as carrier_io, Offer, Reject}};
use sark_h2::{client, conn};
use state::plan;

use crate::{
    client::{call, config::Limits, io, receive, state},
    metadata,
    protocol::{request::Scheme, section},
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Create {
    Connection(conn::Build),
    CallDomain(alloc::Error),
    CallRequests(alloc::Error),
    Output(alloc::Exhausted),
    Ingress(alloc::Error),
}

pub struct Session<'scope, 'd, C = storage::Shared>
where
    C: Storage + o3::buffer::raw::Convert<resident::Shared<'d>>,
{
    pub(in crate::client) brand: marker::PhantomData<fn(&'scope ()) -> &'scope ()>,
    pub(in crate::client) state: state::State<'d, C>,
}

impl<'d> Session<'_, 'd, resident::Shared<'d>> {
    /// Binds receive copies to one resident domain, rejecting a different domain.
    pub fn try_bind(&mut self, budget: resident::Budget<'d>) -> Result<(), conn::Error> {
        self.state.connection.ingress().try_bind(budget)
    }
}

impl<'d> Session<'_, 'd, storage::Shared>
{
    /// Runs a client session under a fresh invariant capability brand.
    pub fn with<R>(
        carrier: client::Plan<section::Plan>,
        run: impl for<'scope> FnOnce(Session<'scope, 'd>) -> R,
    ) -> Result<R, Create> {
        Self::with_limits(carrier, Limits::default(), run)
    }
}

impl<'scope, 'd, C> Session<'scope, 'd, C>
where
    C: Storage + o3::buffer::raw::Convert<resident::Shared<'d>>,
{
    /// Selects the origin scheme emitted by subsequent requests.
    pub fn with_scheme(mut self, scheme: Scheme) -> Self {
        self.state.scheme = scheme;
        self
    }

    /// Runs a session with input storage `C`.
    pub fn with_limits<R>(
        carrier: client::Plan<section::Plan>,
        limits: Limits,
        run: impl for<'brand> FnOnce(Session<'brand, 'd, C>) -> R,
    ) -> Result<R, Create> {
        let plan = plan::Plan::new(limits, carrier);
        let conn = carrier.open().map_err(Create::Connection)?;
        let session = Session::try_plan(plan, conn)?;
        Ok(run(session))
    }

    pub(in crate::client) fn flush<ID: Identity, R: policies::Policy>(
        &mut self,
        prefix: pool::Cursor,
        requests: &mut request::Requests<
            '_,
            '_,
            'd,
            Either<pool::Cursor, pair::Source<o3::buffer::segments::Source<'d>>>,
            ID,
        >,
        done: &R,
    ) -> Result<Flush, Failure> {
        let before = self.state.connection.output().len();
        {
            let prepared = match self.state.connection.transfer().prepare(prefix) {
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
        self.state.drive(before, done).map_err(Failure::Drive)?;
        Ok(Flush::Written)
    }

    pub(in crate::client) fn try_plan<'brand>(
        plan: plan::Plan,
        conn: crate::client::state::Connection<'d, C>,
    ) -> Result<Session<'brand, 'd, C>, Create> {
        Ok(Session {
            brand: marker::PhantomData,
            state: state::State::try_new(plan, conn)?,
        })
    }

    pub(in crate::client) fn start_reply<T>(
        &mut self,
        path: &[u8],
        peer: Option<&[u8]>,
        metadata: &metadata::Metadata,
    ) -> Result<call::unary::Handle<'scope, T>, crate::Status>
    where
        T: state::ticket::Ticket<'d>,
    {
        let state = &mut self.state;
        if state.ingress.closed {
            return Err(crate::Status::new(crate::Code::Unavailable, crate::Reason::ConnectionDraining));
        }
        let headers = crate::protocol::request::Fields::new(path, peer, metadata)?
            .with_scheme(state.scheme);
        let (completion, target) = T::reserve(&mut state.ingress)?;
        let stream = match state.connection.streams().headers().request_key(headers, Boundary::More) {
            Ok(stream) => stream,
            Err(error) => {
                state.release(target);
                return Err(crate::Status::from(error));
            }
        };
        if let Err(error) = state.calls.insert(stream, target) {
            let reset = state.connection.streams().try_cancel(stream, sark_h2::frame::numbers::ErrorCode::RefusedStream);
            state.release(target);
            return Err(crate::Status::insert(error, reset));
        }
        Ok(call::unary::Handle { brand: self.brand, stream, completion })
    }

    pub(in crate::client) fn start_single<T, D: crate::Codec, R: policies::Policy>(
        &mut self,
        path: &[u8],
        peer: Option<&[u8]>,
        metadata: &metadata::Metadata,
        codec: &mut D,
        message: &D::Encode,
        policy: &R,
    ) -> call::Admission<call::unary::Handle<'scope, T>>
    where
        T: state::ticket::Ticket<'d>,
    {
        let payload = match self.state.reserve(codec, message) {
            call::Admission::Ready(payload) => payload,
            call::Admission::Pending => return call::Admission::Pending,
            call::Admission::Rejected(status) => return call::Admission::Rejected(status),
        };
        let call = match self.start_reply::<T>(path, peer, metadata) {
            Ok(call) => call,
            Err(status) => return call::Admission::Rejected(status),
        };
        let state = &mut self.state;
        let result = state::State::<C>::send_body(
            &mut state.calls, &mut state.connection, &mut state.ingress,
            call.stream, payload, Boundary::End, policy,
        );
        if let Err(status) = result {
            let _ = state.cancel(call.stream, policy);
            return call::Admission::Rejected(status);
        }
        call::Admission::Ready(call)
    }

    pub fn start_raw(
        &mut self,
        path: &[u8],
        peer: Option<&[u8]>,
        metadata: &metadata::Metadata,
        payload: &[u8],
    ) -> Result<call::unary::Handle<'scope>, crate::Status> {
        let call = self.start_reply::<receive::UnaryKey>(path, peer, metadata)?;
        self.state.send_bytes(call.stream, payload, Boundary::End, &())?;
        Ok(call)
    }

    pub fn try_start<D: crate::Codec>(
        &mut self,
        path: &[u8],
        peer: Option<&[u8]>,
        metadata: &metadata::Metadata,
        codec: &mut D,
        message: &D::Encode,
    ) -> call::Admission<call::unary::Handle<'scope>> {
        self.start_single::<receive::UnaryKey, _, _>(path, peer, metadata, codec, message, &())
    }

    pub fn poll(
        &mut self,
        call: &call::unary::Handle<'scope>,
    ) -> Result<Option<receive::UnaryResult<'d>>, crate::Status> {
        let mut policy = ();
        self.state
            .poll_unary(call.completion, &mut policy)
            .map(receive::Progress::into_option)
    }

    pub fn try_poll(
        &mut self,
        call: &call::unary::Handle<'scope>,
    ) -> Result<Option<receive::UnaryResult<'d>>, crate::Status> {
        if let Some(result) = self.poll(call)? {
            return Ok(Some(result));
        }
        self.state.ingress.take_error()?;
        Ok(None)
    }

    pub fn cancel_unary(&mut self, call: call::unary::Handle<'scope>) {
        let mut policy = ();
        self.state
            .cancel_unary(call.stream, call.completion, &mut policy);
        self.state.refill(&mut policy);
    }

    pub fn open_request(
        &mut self,
        path: &[u8],
        peer: Option<&[u8]>,
        metadata: &metadata::Metadata,
    ) -> Result<call::request::Stream<'scope>, crate::Status> {
        Ok(call::request::Stream { response: self.start_reply::<receive::UnaryKey>(path, peer, metadata)? })
    }

    pub fn send<T, D: crate::Codec>(
        &mut self,
        stream: &mut call::request::Stream<'scope, T>,
        codec: &mut D,
        message: &D::Encode,
    ) -> call::Admission<()> {
        let mut policy = ();
        self.state
            .send(stream.response.stream, codec, message, &mut policy)
    }

    pub fn finish<T>(
        &mut self,
        stream: call::request::Stream<'scope, T>,
    ) -> Result<call::unary::Handle<'scope, T>, crate::Status> {
        let mut policy = ();
        self.state.finish(stream.response.stream, &mut policy)?;
        Ok(stream.response)
    }

    pub fn cancel_request(&mut self, stream: call::request::Stream<'scope>) {
        let call::unary::Handle {
            stream,
            completion: done,
            ..
        } = stream.response;
        let mut policy = ();
        self.state.cancel_unary(stream, done, &mut policy);
        self.state.refill(&mut policy);
    }

    pub fn try_stream<D: crate::Codec>(
        &mut self,
        path: &[u8],
        target: Option<&[u8]>,
        metadata: &metadata::Metadata,
        codec: &mut D,
        message: &D::Encode,
    ) -> call::Admission<call::response::Stream<'scope>> {
        self.start_single::<receive::StreamKey, _, _>(path, target, metadata, codec, message, &())
    }

    pub fn poll_stream(
        &mut self,
        stream: &call::response::Stream<'scope>,
    ) -> Result<Option<receive::Response<'d>>, crate::Status> {
        let mut policy = ();
        self.state
            .poll_stream(stream.completion, &mut policy)
            .map(receive::Progress::into_option)
    }

    pub fn cancel_stream(&mut self, stream: call::response::Stream<'scope>) {
        let mut policy = ();
        self.state
            .cancel_feed(stream.stream, stream.completion, &mut policy);
        self.state.refill(&mut policy);
    }

    pub fn open_bidi(
        &mut self,
        path: &[u8],
        peer: Option<&[u8]>,
        metadata: &metadata::Metadata,
    ) -> Result<call::bidi::Stream<'scope>, crate::Status> {
        Ok(call::bidi::Stream { response: self.start_reply::<receive::StreamKey>(path, peer, metadata)? })
    }

    pub fn send_half<D: crate::Codec>(
        &mut self,
        send: &mut call::bidi::Send<'scope>,
        codec: &mut D,
        message: &D::Encode,
    ) -> call::Admission<()> {
        let mut policy = ();
        self.state.send(send.stream, codec, message, &mut policy)
    }

    pub fn finish_half(&mut self, send: call::bidi::Send<'scope>) -> Result<(), crate::Status> {
        let mut policy = ();
        self.state.finish(send.stream, &mut policy)
    }

    pub fn cancel_half(&mut self, send: call::bidi::Send<'scope>) {
        let mut policy = ();
        let _ = self.state.cancel(send.stream, &mut policy);
        self.state.refill(&mut policy);
    }

    pub fn cancel_bidi(&mut self, stream: call::bidi::Stream<'scope>) {
        let mut policy = ();
        self.state.cancel_feed(
            stream.response.stream,
            stream.response.completion,
            &mut policy,
        );
        self.state.refill(&mut policy);
    }

    pub fn send_raw(
        &mut self,
        stream: &mut call::bidi::Stream<'scope>,
        payload: &[u8],
    ) -> Result<(), crate::Status> {
        let mut policy = ();
        self.state
            .send_bytes(stream.response.stream, payload, Boundary::More, &mut policy)
    }

    pub fn poll_bidi(
        &mut self,
        stream: &call::bidi::Stream<'scope>,
    ) -> Result<Option<receive::Response<'d>>, crate::Status> {
        let mut policy = ();
        self.state
            .poll_stream(stream.response.completion, &mut policy)
            .map(receive::Progress::into_option)
    }

    pub fn outbound(&self) -> &[u8] {
        self.state.connection.output().first()
    }

    pub fn drain(&mut self, n: usize) -> Result<schedule::Report, crate::Status> {
        let before = self.state.connection.output().len();
        self.state.connection.transfer().drain(n);
        self.state.drive(before, &())
    }

    pub fn take_write(&mut self, prefix: &mut [u8]) -> Result<(carrier_io::Output<o3::buffer::segments::Source<'d>>, Result<schedule::Report, crate::Status>), carrier_io::Error> {
        let before = self.state.connection.output().len();
        let write = match self.state.connection.transfer().take_plain(prefix)? {
            conn::event::Write::Buffered(written) => carrier_io::Output::Buffered(written),
            conn::event::Write::Owned { prefix_len, body, .. }
            | conn::event::Write::Split { prefix_len, body, .. } =>
                carrier_io::Output::Split { prefix_len, body },
        };
        let driven = self.state.drive(before, &());
        Ok((write, driven))
    }

    pub fn outbound_len(&self) -> usize {
        self.state.connection.output().len()
    }

    pub fn owner_cap(&self) -> usize {
        self.state.egress.available()
    }

    pub fn ingest(&mut self, bytes: &[u8]) -> Result<(), crate::Status> {
        self.state.ingress.take_error()?;
        let result = self.state.connection.ingress().ingest(bytes);
        self.state.drive_ingress(result, &())
    }

    pub fn ingest_owned(&mut self, bytes: C) -> Result<(), crate::Status> {
        self.state.ingress.take_error()?;
        let result = self.state.connection.ingress().ingest_owned(bytes);
        self.state.drive_ingress(result, &())
    }

    pub fn ingest_many<I>(&mut self, source: &mut I) -> Result<(), crate::Status>
    where
        I: Iterator<Item = C>,
    {
        self.ingest_many_on(source, &())
    }

    pub fn resume(&mut self) -> Result<(), crate::Status> {
        self.resume_on(&())
    }

    pub fn is_blocked(&self) -> bool {
        self.state.ingress.is_blocked()
    }

    pub(in crate::client) fn ingest_many_on<I, R>(
        &mut self,
        source: &mut I,
        policy: &R,
    ) -> Result<(), crate::Status>
    where
        I: Iterator<Item = C>,
        R: policies::Policy,
    {
        self.state.ingress.take_error()?;
        if self.state.ingress.is_blocked() {
            self.state.drive_ingress(Ok(()), policy)?;
            if self.state.ingress.is_blocked() {
                return Ok(());
            }
        }
        let result = self.state.connection.ingress().ingest_from(source);
        self.state.drive_ingress(result, policy)
    }

    pub(in crate::client) fn resume_on<R: policies::Policy>(
        &mut self,
        done: &R,
    ) -> Result<(), crate::Status> {
        self.state.ingress.take_error()?;
        let result = self.state.connection.ingress().resume();
        self.state.drive_ingress(result, done)
    }
}
