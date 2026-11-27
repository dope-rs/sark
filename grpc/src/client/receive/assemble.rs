use o3::{
    alloc,
    buffer::segments,
};
use sark_core::life::session;
use sark_h2::{conn, stream};

use crate::{
    client::{
        config,
        receive::{
            self, Cancel, Fault, Response, StreamKey, UnaryKey, UnaryResult, budget, claims,
            policies, turn,
        },
        state::calls,
    },
};

pub(in crate::client) struct Assembler<'d>
{
    pub(super) segments: segments::source::Pool<'d>,
    pub(super) claims: claims::Claims<'d>,
    pub(super) budget: budget::Budget,
    pub(super) pending: Option<turn::Pending<'d>>,
    pub(super) fault: Fault,
    pub(in crate::client) closed: bool,
}

impl<'d> Assembler<'d>
{
    pub(in crate::client) fn try_new(limits: config::Limits) -> Result<Self, alloc::Error> {
        let input = limits.input();
        Ok(Self {
            segments: segments::source::Pool::try_new(segments::Plan {
                segments: input.segments(),
                chains: input.segments() / 2,
            })?,
            claims: claims::Claims::try_new(
                limits.unary_count(),
                input.done_count(),
                limits.call_count(),
                input.event_count(),
                limits.unary_count().get(),
            )?,
            budget: budget::Budget::new(input.bytes(), input.owner_count().get()),
            pending: None,
            fault: Fault::new(),
            closed: false,
        })
    }

    pub(in crate::client) fn poll_unary(
        &mut self,
        key: UnaryKey,
    ) -> Result<receive::Progress<Result<UnaryResult<'d>, crate::Status>>, crate::Status> {
        let delivery = match self.claims.poll_unary(key)? {
            receive::Progress::Ready(delivery) => delivery,
            receive::Progress::Pending(index) => return Ok(receive::Progress::Pending(index)),
        };
        self.fault.release(&mut self.budget, delivery.charge);
        self.take_error()?;
        Ok(receive::Progress::Ready(delivery.value))
    }

    pub(in crate::client) fn claim_unary(&mut self) -> Result<UnaryKey, crate::Status> {
        self.claims.claim_unary()
    }

    pub(in crate::client) fn cancel_unary(&mut self, key: UnaryKey) -> Cancel {
        match self.claims.cancel_unary(key) {
            Ok(claims::UnaryCancel::Missing) => Cancel::Missing,
            Ok(claims::UnaryCancel::Complete(charge)) => {
                self.fault.release(&mut self.budget, charge);
                Cancel::Complete(key.slot())
            }
            Err(error) => {
                self.fault.store(crate::Status::claim(error));
                Cancel::Missing
            }
        }
    }

    pub(in crate::client) fn claim_stream(&mut self) -> Result<StreamKey, crate::Status> {
        self.claims.claim_stream()
    }

    pub(in crate::client) fn poll_stream(
        &mut self,
        key: StreamKey,
    ) -> Result<receive::Progress<Result<Response<'d>, crate::Status>>, crate::Status> {
        let delivery = match self.claims.poll_stream(key)? {
            receive::Progress::Ready(delivery) => delivery,
            receive::Progress::Pending(index) => return Ok(receive::Progress::Pending(index)),
        };
        self.fault.release(&mut self.budget, delivery.charge);
        self.take_error()?;
        Ok(receive::Progress::Ready(delivery.value))
    }

    pub(in crate::client) fn cancel_feed(&mut self, key: StreamKey) -> Cancel {
        match self
            .claims
            .cancel_feed(key, &mut self.fault, &mut self.budget)
        {
            Ok(cancel) => cancel,
            Err(error) => {
                self.fault.store(crate::Status::claim(error));
                Cancel::Missing
            }
        }
    }

    pub(super) fn cancel_reply(&mut self, response: calls::Response<'d>) -> Cancel {
        let calls::Response {
            target, message, ..
        } = response;
        self.fault
            .release(&mut self.budget, message.map(|buffered| buffered.charge));
        match target {
            calls::Target::Unary(key) => self.cancel_unary(key),
            calls::Target::Streaming(key) => self.cancel_feed(key),
        }
    }

    pub(in crate::client) fn cancel<R: policies::Policy>(
        &mut self,
        response: Option<calls::Response<'d>>,
        policy: &R,
    ) -> Option<calls::Target> {
        let response = response?;
        let target = response.target;
        if let Cancel::Complete(slot) = self.cancel_reply(response) {
            policy.complete(slot);
        }
        Some(target)
    }

    pub(super) fn push_unary<R: policies::Policy>(
        &mut self,
        key: UnaryKey,
        value: Result<UnaryResult<'d>, crate::Status>,
        charge: Option<budget::Charge>,
        policy: &R,
    ) -> Result<(), crate::Status> {
        let slot = key.slot();
        self.claims
            .push_unary(key, value, charge)
            .map_err(|error| error.status(&mut self.fault, &mut self.budget))?;
        policy.complete(slot);
        Ok(())
    }

    pub(super) fn push_event<R: policies::Policy>(
        &mut self,
        key: StreamKey,
        value: Result<Response<'d>, crate::Status>,
        charge: Option<budget::Charge>,
        policy: &R,
    ) -> Result<(), crate::Status> {
        let slot = key.slot(self.claims.offset);
        self.claims
            .push_event(key, value, charge)
            .map_err(|error| error.status(&mut self.fault, &mut self.budget))?;
        policy.complete(slot);
        Ok(())
    }

    pub(in crate::client) fn take_error(&mut self) -> Result<(), crate::Status> {
        self.fault.take()
    }

    pub(in crate::client) const fn is_blocked(&self) -> bool {
        self.pending.is_some()
    }

    /// Releases only this stream's pending event before its call is retired.
    pub(in crate::client) fn discard(&mut self, stream: stream::Key) {
        let matches = match self.pending.as_ref() {
            Some(
                turn::Pending::Head {
                    stream: pending, ..
                }
                | turn::Pending::Data {
                    stream: pending, ..
                }
                | turn::Pending::Reset {
                    stream: pending, ..
                },
            ) => *pending == stream,
            Some(turn::Pending::GoAway { .. }) | None => false,
        };
        if matches {
            self.pending = None;
        }
    }

    pub(in crate::client) fn refill<C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>, R: policies::Policy>(
        &mut self,
        conn: &mut crate::client::state::Connection<'d, C>,
        calls: &mut calls::Store<'d>,
        policy: &R,
    ) {
        if self.fault.has_error() {
            return;
        }
        if (self.pending.is_some() || conn.ingress().has_event())
            && let Err(status) = self.drive(conn, calls, Ok(()), policy)
        {
            self.fault.store(status);
            return;
        }
        if self.pending.is_none() && conn.ingress().is_blocked() {
            let result = conn.ingress().resume();
            if let Err(status) = self.drive(conn, calls, result, policy) {
                self.fault.store(status);
            }
        }
    }

    pub(in crate::client) fn drive<C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>, R: policies::Policy>(
        &mut self,
        conn: &mut crate::client::state::Connection<'d, C>,
        calls: &mut calls::Store<'d>,
        result: Result<(), conn::Error>,
        policy: &R,
    ) -> Result<(), crate::Status> {
        self.take_error()?;
        turn::Turn::new(self, conn, calls, policy).run(result)
    }
}
