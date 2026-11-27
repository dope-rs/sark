use sark_core::{
    life::session,
    manifold::{
        client::event::{self, Classify as _, Shutdown},
        schedule,
        stream::{Boundary, Section},
    },
};
use sark_h2::{conn::{self, Error, event::Event}, frame::numbers::ErrorCode, stream};
use state::calls;

use crate::{
    Reason,
    client::{
        receive::{self, data, policies},
        state,
    },
    message,
    protocol::{response, section},
};

pub(super) enum Pending<'d>
{
    Head {
        stream: stream::Key,
        fields: section::Owner,
        section: Section,
        boundary: Boundary,
    },
    Data {
        stream: stream::Key,
        data: message::DataChunk<'d, conn::event::Permit>,
        boundary: Boundary,
        ready: Option<message::Frame<'d>>,
    },
    Reset {
        stream: stream::Key,
        status: crate::Status,
    },
    GoAway {
        boundary: stream::Id,
        shutdown: Shutdown,
        next: usize,
    },
}

#[repr(u8)]
enum Drain {
    Idle,
    Progress,
    Blocked,
}

const _: () = assert!(core::mem::size_of::<Drain>() == core::mem::size_of::<u8>());

pub(super) struct Turn<'a, 'd, C, R>
where
    C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>,
    R: policies::Policy,
{
    pub(super) assembler: &'a mut receive::Assembler<'d>,
    pub(super) connection: &'a mut crate::client::state::Connection<'d, C>,
    pub(super) calls: &'a mut calls::Store<'d>,
    pub(super) policy: &'a R,
}

impl<'a, 'd, C, R> Turn<'a, 'd, C, R>
where
    C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>,
    R: policies::Policy,
{
    pub(super) fn new(
        assembly: &'a mut receive::Assembler<'d>,
        conn: &'a mut crate::client::state::Connection<'d, C>,
        calls: &'a mut calls::Store<'d>,
        policy: &'a R,
    ) -> Self {
        Self {
            assembler: assembly,
            connection: conn,
            calls,
            policy,
        }
    }

    pub(super) fn run(mut self, mut result: Result<(), Error>) -> Result<(), crate::Status> {
        loop {
            let drain = self.drain()?;
            let assembly = &mut *self.assembler;
            let policy = self.policy;
            self.calls.drive(
                self.connection,
                schedule::Egress::Unchanged,
                assembly, policy,
            )?;
            match (drain, &result) {
                (_, Ok(())) => return Ok(()),
                (Drain::Blocked, Err(error)) if error.kind() == event::Error::Blocked => {
                    return Ok(());
                }
                (Drain::Progress, Err(error)) if error.kind() == event::Error::Blocked => {
                    result = self.connection.ingress().resume();
                }
                (_, Err(_)) => return result.map_err(crate::Status::from),
            }
        }
    }

    fn drain(&mut self) -> Result<Drain, crate::Status> {
        let mut progress = Drain::Idle;
        loop {
            let blocked = match self.assembler.pending.take() {
                Some(pending) => self.step(pending)?,
                None => {
                    let Some(event) = self.connection.ingress().poll_event() else { return Ok(progress); };
                    let blocked = match event {
                        Event::Headers { stream_id, head, section, boundary } => {
                            let (fields, selection, _) = head.into_parts();
                            let () = selection.into_inner();
                            self.head(stream_id, fields, section, boundary)?
                        }
                        Event::Data { stream_id, data, boundary } =>
                            data::Data::new(self, stream_id, message::DataChunk::new(data), boundary, None).run()?,
                        Event::StreamReset { stream_id, error, .. } =>
                            self.reset(stream_id, crate::Status::reset(error.reason()))?,
                        Event::GoAway { last_stream_id, error, .. } =>
                            self.goaway(last_stream_id, match error {
                                ErrorCode::NoError => Shutdown::Clean,
                                _ => Shutdown::Failed,
                            }, 0)?,
                        _ => continue,
                    };
                    progress = Drain::Progress;
                    blocked
                }
            };
            if blocked { return Ok(Drain::Blocked); }
        }
    }

    fn step(&mut self, pending: Pending<'d>) -> Result<bool, crate::Status> {
        match pending {
            Pending::Head {
                stream,
                fields,
                section,
                boundary,
            } => self.head(stream, fields, section, boundary),
            Pending::Data {
                stream,
                data,
                boundary,
                ready,
            } => data::Data::new(self, stream, data, boundary, ready).run(),
            Pending::Reset { stream, status } => self.reset(stream, status),
            Pending::GoAway {
                boundary,
                shutdown,
                next,
            } => self.goaway(boundary, shutdown, next),
        }
    }

    fn head(
        &mut self,
        stream: stream::Key,
        fields: section::Owner,
        section: Section,
        boundary: Boundary,
    ) -> Result<bool, crate::Status> {
        if matches!(section, Section::Trailing) {
            if matches!(boundary, Boundary::More) {
                return Err(crate::Status::new(
                    crate::Code::Internal,
                    Reason::TrailersWithoutEnd,
                ));
            }
            let response = self
                .response(stream)
                .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::EventUnknown))?;
            let mode = response.target.mode();
            let http = response.http_status;
            if !self.assembler.claims.try_ready(mode)? {
                self.assembler.pending = Some(Pending::Head {
                    stream,
                    fields,
                    section,
                    boundary,
                });
                return Ok(true);
            }
            let status = match crate::Status::from_owner(fields, section, http) {
                Ok(status) => status,
                Err(status) => return self.reset(stream, status),
            };
            self.finish(stream, status)?;
            return Ok(false);
        }

        let response = self
            .calls
            .response_mut(stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::EventUnknown))?;
        let mode = response.target.mode();
        if !self.assembler.claims.try_ready(mode)?
            && (mode == calls::ResponseMode::Streaming || matches!(boundary, Boundary::End))
        {
            self.assembler.pending = Some(Pending::Head {
                stream,
                fields,
                section,
                boundary,
            });
                return Ok(true);
        }
        if matches!(boundary, Boundary::End) {
            let status = match crate::Status::from_owner(fields, section, None) {
                Ok(status) => status,
                Err(status) => return self.reset(stream, status),
            };
            self.finish(stream, status)?;
            return Ok(false);
        }
        let head = match response::Head::from_owner(fields) {
            Ok(head) => head,
            Err(status) => return self.reset(stream, status),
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
                self.assembler.push_event(
                    target, Ok(receive::Response::Headers { metadata }), None, self.policy,
                )?;
            }
        }
        Ok(false)
    }

    fn reset(
        &mut self,
        stream: stream::Key,
        status: crate::Status,
    ) -> Result<bool, crate::Status> {
        let record = self
            .calls.records
            .get(stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::ResetUnknown))?;
        let Some(response) = record.response.as_ref() else {
            self.cancel(stream);
            return Ok(false);
        };
        let mode = response.target.mode();
        if !self.assembler.claims.try_ready(mode)? {
            self.assembler.pending = Some(Pending::Reset { stream, status });
                return Ok(true);
        }
        self.finish_reset(stream, status)?;
        Ok(false)
    }

    /// Closed admission keeps the visited prefix complete; cancellation only removes slots.
    fn goaway(
        &mut self,
        boundary: stream::Id,
        shutdown: Shutdown,
        next: usize,
    ) -> Result<bool, crate::Status> {
        self.assembler.closed = true;
        for index in next..self.calls.records.capacity() {
            let Some(stream) = self.calls.records.key_at(index) else {
                continue;
            };
            if matches!(shutdown, Shutdown::Clean) && stream.id() <= boundary
            {
                continue;
            }
            let Some(response) = self.response(stream) else {
                continue;
            };
            if !self.assembler.claims.try_ready(response.target.mode())? {
                self.assembler.pending = Some(Pending::GoAway {
                    boundary,
                    shutdown,
                    next: index,
                });
                return Ok(true);
            }
            let reason = match shutdown {
                Shutdown::Clean => Reason::ShutdownPending,
                Shutdown::Failed => Reason::ShutdownFailed,
            };
            self.finish_reset(stream, crate::Status::new(crate::Code::Unavailable, reason))?;
        }
        Ok(false)
    }

    pub(super) fn finish(
        &mut self,
        stream: stream::Key,
        status: crate::Status,
    ) -> Result<(), crate::Status> {
        let response = self
            .calls
            .finish(stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::TerminalUnknown))?;
        let result = if response.deframer.is_idle() {
            Ok(status)
        } else {
            Err(message::Error::Incomplete.into())
        };
        self.publish(response, result)
    }

    pub(super) fn finish_reset(
        &mut self,
        stream: stream::Key,
        status: crate::Status,
    ) -> Result<(), crate::Status> {
        let mut record = self.calls.cancel(self.connection, stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::ResetUnknown))?;
        let response = record
            .response
            .take()
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::TerminalUnknown))?;
        self.publish(response, Err(status))
    }

    fn publish(
        &mut self,
        response: calls::Response<'d>,
        result: Result<crate::Status, crate::Status>,
    ) -> Result<(), crate::Status> {
        let calls::Response {
            target,
            metadata,
            message,
            ..
        } = response;
        let (message, charge) = match message {
            Some(calls::Buffered { frame, charge }) => (Some(frame), Some(charge)),
            None => (None, None),
        };
        match target {
            calls::Target::Unary(target) => {
                let value = match result {
                    Ok(status) => Ok(receive::UnaryResult {
                        metadata,
                        message,
                        status,
                    }),
                    Err(status) => Err(status),
                };
                self.assembler
                    .push_unary(target, value, charge, self.policy)?;
            }
            calls::Target::Streaming(target) => {
                let value = match result {
                    Ok(status) => Ok(receive::Response::Trailers { status }),
                    Err(status) => Err(status),
                };
                self.assembler
                    .push_event(target, value, charge, self.policy)?;
            }
        }
        Ok(())
    }

    fn response(&self, stream: stream::Key) -> Option<&calls::Response<'d>> {
        self.calls.records
            .get(stream)
            .and_then(|record| record.response.as_ref())
    }

    pub(super) fn cancel(&mut self, stream: stream::Key) {
        if let Some(record) = self.calls.cancel(self.connection, stream) {
            let _ = self.assembler.cancel(record.response, self.policy);
        }
    }
}
