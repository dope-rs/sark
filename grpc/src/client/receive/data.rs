use o3::{buffer::segments, depot::capacity};
use receive::budget::Admit;
use sark_core::{
    life::session,
    manifold::{
        stream::Boundary,
    },
};
use sark_h2::{conn, stream};

use crate::{
    Reason,
    client::{
        receive::{self, policies, turn},
        state::calls,
    },
    message,
};

enum Resource {
    Segments,
    Chains,
}

pub(super) struct Data<'a, 'turn, 'd, C, R>
where
    C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>,
    R: policies::Policy,
{
    turn: &'a mut turn::Turn<'turn, 'd, C, R>,
    stream: stream::Key,
    data: message::DataChunk<'d, conn::event::Permit>,
    boundary: Boundary,
    ready: Option<message::Frame<'d>>,
}

impl<'a, 'turn, 'd, C, R> Data<'a, 'turn, 'd, C, R>
where
    C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>,
    R: policies::Policy,
{
    pub(super) fn new(
        turn: &'a mut turn::Turn<'turn, 'd, C, R>,
        stream: stream::Key,
        data: message::DataChunk<'d, conn::event::Permit>,
        boundary: Boundary,
        ready: Option<message::Frame<'d>>,
    ) -> Self {
        Self {
            turn,
            stream,
            data,
            boundary,
            ready,
        }
    }

    pub(super) fn run(mut self) -> Result<bool, crate::Status> {
        let response = self
            .turn
            .calls
            .response_mut(self.stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::EventUnknown))?;
        let http = response.http_status;
        let discard = http.is_some() && !response.grpc;
        if discard && matches!(self.boundary, Boundary::More) {
            return Ok(false);
        }
        loop {
            if !self
                .turn
                .assembler
                .claims
                .try_ready(response.target.mode())?
            {
                return Ok(self.blocked());
            }
            if discard {
                break;
            }
            let message = match self.ready.take() {
                Some(message) => message,
                None => {
                    match response
                        .deframer
                        .next(&mut self.data, &self.turn.assembler.segments)
                    {
                        Ok(Some(message)) => match message.into_plain() {
                            Ok(message) => message,
                            Err(status) => return self.reject(status),
                        },
                        Ok(None) => break,
                        Err(message::Error::Transfer(segments::Error::SegmentCapacity(cause))) => {
                            return self.storage(Resource::Segments, cause);
                        }
                        Err(message::Error::Transfer(segments::Error::ChainCapacity(cause))) => {
                            return self.storage(Resource::Chains, cause);
                        }
                        Err(
                            error @ (message::Error::BadCompressionFlag(_)
                            | message::Error::MessageTooLarge { .. }),
                        ) => {
                            return self.reject(error.into());
                        }
                        Err(status) => {
                            let status = crate::Status::from(status);
                            self.turn.cancel(self.stream);
                            return Err(status);
                        }
                    }
                }
            };
            if response.target.mode() == calls::ResponseMode::Unary && response.message.is_some() {
                drop(message);
                return self.reject(crate::Status::new(crate::Code::Unimplemented, Reason::UnaryResponseMany));
            }
            let charge = match self.turn.assembler.budget.admit(message.payload.len()) {
                Ok(Admit::Ready(charge)) => charge,
                Ok(Admit::Blocked(status)) => {
                    self.ready = Some(message);
                    return self.budget(status);
                }
                Err(status) => {
                    drop(message);
                    return self.reject(status);
                }
            };
            match response.target {
                calls::Target::Unary(_) => {
                    response.message = Some(calls::Buffered { frame: message, charge });
                }
                calls::Target::Streaming(key) => {
                    if let Err(status) = self.turn.assembler.push_event(
                        key, Ok(receive::Response::Message { message }), Some(charge), self.turn.policy,
                    ) {
                        self.turn.cancel(self.stream);
                        return Err(status);
                    }
                }
            }
            if self.data.is_empty() {
                break;
            }
        }
        if matches!(self.boundary, Boundary::End) {
            if !self
                .turn
                .assembler
                .claims
                .try_ready(response.target.mode())?
            {
                return Ok(self.blocked());
            }
            if let Some(status) = http {
                self.turn.finish(self.stream, crate::Status::from(status))?;
                return Ok(false);
            }
            let record = self.turn.calls.cancel(self.turn.connection, self.stream)
                .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::DataUnknown))?;
            let _ = self.turn.assembler.cancel(record.response, self.turn.policy);
            return Err(crate::Status::new(
                crate::Code::Internal,
                Reason::StatusMissing,
            ));
        }
        Ok(false)
    }

    /// The loop admitted this call's delivery slot before rejecting its message.
    fn reject(self, status: crate::Status) -> Result<bool, crate::Status> {
        self.turn.finish_reset(self.stream, status)?;
        Ok(false)
    }

    /// The loop admitted this call's delivery slot before the capacity failure.
    fn budget(self, status: crate::Status) -> Result<bool, crate::Status> {
        if self
            .turn
            .assembler
            .budget
            .can_release(self.turn.calls.charges())
        {
            return Ok(self.blocked());
        }
        self.reject(status)
    }

    /// Transfer shortages precede mutation of this destination pool. Unfinished
    /// responses own disjoint nodes and descriptors; every other occupied slot
    /// belongs to a queued or already polled delivery that consumers can release.
    fn storage(
        self,
        resource: Resource,
        cause: capacity::Shortage,
    ) -> Result<bool, crate::Status> {
        let mut used = segments::Plan {
            segments: 0,
            chains: 0,
        };
        let pool = &self.turn.assembler.segments;
        for response in self.turn.calls.responses() {
            for source in response.deframer.payload().into_iter().chain(
                response.message.as_ref().map(|held| &held.frame.payload),
            ) {
                let actual = pool.usage(source);
                used.segments += actual.segments;
                used.chains += actual.chains;
            }
        }
        let cap = pool.capacity();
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
            return Ok(self.blocked());
        }
        self.reject(message::Error::Transfer(error).into())
    }

    fn blocked(self) -> bool {
        self.turn.assembler.pending = Some(turn::Pending::Data {
            stream: self.stream,
            data: self.data,
            boundary: self.boundary,
            ready: self.ready,
        });
        true
    }
}
