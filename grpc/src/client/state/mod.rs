use o3::{buffer::pool, depot::raw::Arena};

use sark_core::{
    life::session,
    manifold::{
        schedule,
        stream::Boundary,
    },
};
use sark_h2::{conn, stream};

use crate::{
    client::{
        call,
        receive::{self, policies},
        session::Create,
    },
    protocol::{request, section},
};

pub(super) mod calls;
pub(crate) mod output;
pub(in crate::client) mod plan;
pub(super) mod ticket;

pub(in crate::client) type Connection<'d, C> = conn::machine::Connection<'d, sark_h2::ClientRole, section::Plan, C>;

pub(super) struct State<'d, C>
where
    C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>,
{
    pub(in crate::client) scheme: request::Scheme,
    pub(super) connection: crate::client::state::Connection<'d, C>,
    pub(super) calls: calls::Store<'d>,
    pub(super) egress: pool::Pool,
    pub(super) ingress: receive::Assembler<'d>,
}

impl<'d, C> State<'d, C>
where
    C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>,
{
    pub(super) fn try_new(
        plan: plan::Plan,
        conn: crate::client::state::Connection<'d, C>,
    ) -> Result<Self, Create> {
        let limits = plan.limits;
        Ok(Self {
            scheme: plan.scheme,
            connection: conn,
            calls: calls::Store {
                records: schedule::Runtime::try_bounded(limits.call_count(), limits.call_count())
                    .map_err(Create::CallDomain)?,
                requests: Arena::try_new(limits.output().owner_count().get())
                    .map_err(Create::CallRequests)?,
                max_message_len: limits.bytes(),
            },
            egress: pool::Pool::try_from(limits.layout()).map_err(Create::Output)?,
            ingress: receive::Assembler::try_new(limits).map_err(Create::Ingress)?,
        })
    }

    pub(super) fn release(&mut self, target: calls::Target) {
        match target {
            calls::Target::Unary(key) => {
                self.ingress.cancel_unary(key);
            }
            calls::Target::Streaming(key) => {
                self.ingress.cancel_feed(key);
            }
        }
    }

    pub(super) fn poll_unary<R: policies::Policy>(
        &mut self,
        key: receive::UnaryKey,
        policy: &R,
    ) -> Result<receive::Progress<receive::UnaryResult<'d>>, crate::Status> {
        let result = match self.ingress.poll_unary(key)? {
            receive::Progress::Ready(result) => result,
            receive::Progress::Pending(index) => return Ok(receive::Progress::Pending(index)),
        };
        self.refill(policy);
        Ok(receive::Progress::Ready(result?))
    }

    pub(super) fn cancel_unary<R: policies::Policy>(
        &mut self,
        stream: stream::Key,
        key: receive::UnaryKey,
        policy: &R,
    ) {
        if self.cancel(stream, policy).is_none() {
            self.ingress.cancel_unary(key);
        }
    }

    pub(super) fn poll_stream<R: policies::Policy>(
        &mut self,
        key: receive::StreamKey,
        policy: &R,
    ) -> Result<receive::Progress<receive::Response<'d>>, crate::Status> {
        match self.ingress.poll_stream(key)? {
            receive::Progress::Ready(result) => {
                self.refill(policy);
                Ok(receive::Progress::Ready(result?))
            }
            receive::Progress::Pending(index) => {
                self.ingress.take_error()?;
                Ok(receive::Progress::Pending(index))
            }
        }
    }

    pub(super) fn cancel_feed<R: policies::Policy>(
        &mut self,
        stream: stream::Key,
        key: receive::StreamKey,
        policy: &R,
    ) {
        if self.cancel(stream, policy).is_none() {
            self.ingress.cancel_feed(key);
        }
    }

    pub(super) fn drive<R: policies::Policy>(
        &mut self,
        before: usize,
        policy: &R,
    ) -> Result<schedule::Report, crate::Status> {
        let egress = if self.connection.output().len() < before {
            schedule::Egress::Released
        } else {
            schedule::Egress::Unchanged
        };
        self.calls.drive(&mut self.connection, egress, &mut self.ingress, policy)
    }

    pub(super) fn drive_ingress<R: policies::Policy>(
        &mut self,
        result: Result<(), conn::Error>,
        policy: &R,
    ) -> Result<(), crate::Status> {
        self.ingress.drive(
            &mut self.connection,
            &mut self.calls,
            result,
            policy,
        )
    }

    pub(super) fn refill<R: policies::Policy>(&mut self, policy: &R) {
        self.ingress.refill(
            &mut self.connection,
            &mut self.calls,
            policy,
        );
    }

    pub(super) fn cancel<R: policies::Policy>(
        &mut self,
        stream: stream::Key,
        policy: &R,
    ) -> Option<calls::Target> {
        self.ingress.discard(stream);
        let record = self.calls.cancel(&mut self.connection, stream)?;
        self.ingress.cancel(record.response, policy)
    }

    pub(super) fn send<D: crate::Codec, R: policies::Policy>(
        &mut self,
        stream: stream::Key,
        codec: &mut D,
        message: &D::Encode,
        policy: &R,
    ) -> call::Admission<()> {
        let payload = match self.reserve(codec, message) {
            call::Admission::Ready(request) => request,
            call::Admission::Pending => return call::Admission::Pending,
            call::Admission::Rejected(status) => {
                return call::Admission::Rejected(status);
            }
        };
        let result = Self::send_body(
            &mut self.calls,
            &mut self.connection,
            &mut self.ingress,
            stream,
            payload,
            Boundary::More,
            policy,
        );
        if let Err(status) = result {
            let _ = self.cancel(stream, policy);
            return call::Admission::Rejected(status);
        }
        call::Admission::Ready(())
    }

    pub(super) fn finish<R: policies::Policy>(
        &mut self,
        stream: stream::Key,
        policy: &R,
    ) -> Result<(), crate::Status> {
        let result = self.finish_request(stream, policy);
        if result.is_err() {
            self.cancel(stream, policy);
        }
        result
    }
}
