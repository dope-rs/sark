//! Client response values and receive-side assembly.
use std::{
    convert::Infallible,
    mem::{align_of, replace, size_of},
    ptr,
};

use dope::core::driver::schedule::ready::wake::table;
use o3::{
    alloc,
    base::num::bounded,
    buffer::{
        resident, segments,
        storage::{NonEmpty, Shared},
    },
    depot::{
        self,
        arena::slab::{self, key},
        capacity,
    },
    mem,
};
use sark_core::manifold::{
    client::event::{Classify as _, Error::Blocked, Shutdown},
    schedule,
    stream::{Boundary, Section},
};
use sark_h2::{
    conn::{
        self,
        event::{self, Event},
    },
    frame::numbers::ErrorCode,
    stream,
};

use crate::{
    Reason,
    client::{
        Connection, config,
        state::{
            calls,
            ticket::{Consume, Ticket},
        },
    },
    message, metadata,
    protocol::{response, section},
};

pub(crate) mod budget;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::client) struct Index(usize);

/// The pending index is retained from the same checked claim as the poll.
pub(in crate::client) enum Progress<T> {
    Ready(T),
    Pending(Index),
}

impl Index {
    const fn new(index: usize) -> Self {
        Self(index)
    }

    pub(in crate::client) const fn index(self) -> usize {
        self.0
    }
}

const _: () = {
    assert!(size_of::<Index>() == size_of::<usize>());
    assert!(align_of::<Index>() == align_of::<usize>());
};

pub struct UnaryResult<'d> {
    pub metadata: metadata::Decoded,
    pub message: Option<message::Frame<'d>>,
    pub status: crate::Status,
}

impl<'d> UnaryResult<'d> {
    pub(in crate::client) fn take_payload(&mut self) -> Result<message::Frame<'d>, crate::Status> {
        if self.status.code() != crate::Code::Ok {
            return Err(replace(&mut self.status, crate::Status::ok()));
        }
        match self.message.take() {
            Some(frame) => Ok(frame),
            None => Err(crate::Status::new(
                crate::Code::Internal,
                Reason::UnaryResponse,
            )),
        }
    }

    pub fn into_decoded<D: crate::Codec>(
        mut self,
        codec: &mut D,
    ) -> Result<D::Owned<'d>, crate::Status> {
        let frame = self.take_payload()?;
        drop(self);
        codec.decode_frame(frame)
    }
}

type Response<'d> = Decoded<message::Frame<'d>>;

/// One value delivered by an affine response stream.
pub enum Decoded<T> {
    Headers { metadata: metadata::Decoded },
    Message { message: T },
    Trailers { status: crate::Status },
}

impl<'d> Decoded<message::Frame<'d>> {
    pub fn into_decoded<D: crate::Codec>(
        self,
        codec: &mut D,
    ) -> Result<Decoded<D::Owned<'d>>, crate::Status> {
        Ok(match self {
            Self::Headers { metadata } => Decoded::Headers { metadata },
            Self::Message { message } => Decoded::Message {
                message: codec.decode_frame(message)?,
            },
            Self::Trailers { status } => {
                if status.code() != crate::Code::Ok {
                    return Err(status);
                }
                Decoded::Trailers { status }
            }
        })
    }
}

#[derive(Debug)]
pub(crate) enum UnaryTag {}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct UnaryKey(key::Handle<UnaryTag>);

impl UnaryKey {
    pub(in crate::client) const fn slot(self) -> Index {
        Index::new(self.0.index() as usize)
    }
}

#[derive(Debug)]
pub(crate) enum StreamTag {}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct StreamKey(key::Handle<StreamTag>);

impl StreamKey {
    pub(in crate::client) const fn slot(self, offset: usize) -> Index {
        Index::new(offset + self.0.index() as usize)
    }
}

pub(in crate::client) enum Cancel {
    Missing,
    Complete(Index),
}

pub(in crate::client) struct Fault(mem::raw::Storage<crate::Status>);

impl Fault {
    const fn new() -> Self {
        Self(mem::raw::Storage::new(()))
    }

    fn release(&mut self, budget: &mut budget::Budget, charge: Option<budget::Charge>) {
        let Some(charge) = charge else {
            return;
        };
        if let Err(error) = budget.release(charge) {
            self.store(crate::Status::from(error));
        }
    }

    fn reject(
        &mut self,
        budget: &mut budget::Budget,
        error: Error,
        charge: Option<budget::Charge>,
    ) -> crate::Status {
        self.release(budget, charge);
        match self.take() {
            Some(error) => error.take().0,
            None => crate::Status::claim(error),
        }
    }

    pub(in crate::client) fn store(&mut self, error: crate::Status) {
        if let Some(slot) = self.0.vacant() {
            slot.insert(error);
        }
    }

    pub(in crate::client) fn take(&mut self) -> Option<mem::raw::Occupied<'_, crate::Status>> {
        self.0.occupied()
    }

    pub(in crate::client) const fn has_error(&self) -> bool {
        self.0.get().is_some()
    }
}

const _: () = {
    assert!(size_of::<UnaryKey>() == size_of::<key::Handle<UnaryTag>>());
    assert!(align_of::<UnaryKey>() == align_of::<key::Handle<UnaryTag>>());
    assert!(size_of::<StreamKey>() == size_of::<key::Handle<StreamTag>>());
    assert!(align_of::<StreamKey>() == align_of::<key::Handle<StreamTag>>());
};

pub(in crate::client) struct Assembler<'d> {
    pub(in crate::client) segments:
        mem::raw::Owner<segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>>,
    pub(in crate::client) claims: Claims<'d>,
    pub(in crate::client) pending: Option<Pending<'d>>,
    pub(in crate::client) fault: Fault,
    pub(in crate::client) closed: bool,
}

pub(in crate::client) enum Pending<'d> {
    Head {
        stream: stream::Key,
        fields: section::Owner,
        boundary: Boundary,
    },
    Trailers {
        stream: stream::Key,
        fields: section::Owner,
    },
    Data {
        stream: stream::Key,
        data: event::raw::DataPayload<'d>,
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

const _: () = assert!(size_of::<Drain>() == size_of::<u8>());

enum Resource {
    Segments,
    Chains,
}

impl<'d> Assembler<'d> {
    pub(in crate::client) fn try_new(limits: config::Limits) -> Result<Self, alloc::Error> {
        let input = limits.input();
        Ok(Self {
            segments: segments::raw::Header::try_new(segments::Plan {
                segments: input.segments(),
                chains: input.segments() / 2,
            })?,
            claims: Claims::try_new(limits)?,
            pending: None,
            fault: Fault::new(),
            closed: false,
        })
    }

    /// Releases only this stream's pending event before its call is retired.
    pub(in crate::client) fn discard(&mut self, stream: stream::Key) {
        let matches = match self.pending.as_ref() {
            Some(
                Pending::Head {
                    stream: pending, ..
                }
                | Pending::Trailers {
                    stream: pending, ..
                }
                | Pending::Data {
                    stream: pending, ..
                }
                | Pending::Reset {
                    stream: pending, ..
                },
            ) => *pending == stream,
            Some(Pending::GoAway { .. }) | None => false,
        };
        if matches {
            self.pending = None;
        }
    }

    pub(in crate::client) fn drive(
        &mut self,
        calls: &mut calls::Store<'d>,
        conn: &mut Connection<'d>,
        mut result: Result<(), conn::Error>,
        waiters: &table::Table<'d>,
    ) -> Result<(), crate::Status> {
        if let Some(error) = self.fault.take() {
            return Err(error.take().0);
        }
        loop {
            let drain = {
                let mut progress = Drain::Idle;
                loop {
                    let blocked = match self.pending.take() {
                        Some(pending) => match pending {
                            Pending::Head {
                                stream,
                                fields,
                                boundary,
                            } => self.head(calls, conn, waiters, stream, fields, boundary),
                            Pending::Trailers { stream, fields } => {
                                self.trailers(calls, conn, waiters, stream, fields)
                            }
                            Pending::Data {
                                stream,
                                data,
                                boundary,
                                ready,
                            } => self.data(calls, conn, waiters, stream, ready, data, boundary),
                            Pending::Reset { stream, status } => {
                                self.reset(calls, conn, waiters, stream, status)
                            }
                            Pending::GoAway {
                                boundary,
                                shutdown,
                                next,
                            } => self.goaway(calls, conn, waiters, boundary, shutdown, next),
                        }?,
                        None => {
                            let Some(event) = conn.ingress().poll_event() else {
                                break progress;
                            };
                            let blocked = match event {
                                Event::Head {
                                    stream_id: stream,
                                    head,
                                    boundary,
                                } => {
                                    let (fields, select, _) = head.into_parts();
                                    let () = select.into_inner();
                                    self.head(calls, conn, waiters, stream, fields, boundary)?
                                }
                                Event::Trailers {
                                    stream_id: stream,
                                    head,
                                    boundary,
                                } => {
                                    let (fields, select, ()) = head.into_parts();
                                    let () = select.into_inner();
                                    if matches!(boundary, Boundary::More) {
                                        return Err(crate::Status::new(
                                            crate::Code::Internal,
                                            Reason::TrailersWithoutEnd,
                                        ));
                                    }
                                    self.trailers(calls, conn, waiters, stream, fields)?
                                }
                                Event::Data {
                                    stream_id: stream,
                                    data,
                                    boundary,
                                } => {
                                    self.data(calls, conn, waiters, stream, None, data, boundary)?
                                }
                                Event::StreamReset {
                                    stream_id: stream,
                                    error,
                                    ..
                                } => self.reset(
                                    calls,
                                    conn,
                                    waiters,
                                    stream,
                                    crate::Status::reset(error.reason()),
                                )?,
                                Event::GoAway {
                                    last_stream_id: last,
                                    error,
                                    ..
                                } => self.goaway(
                                    calls,
                                    conn,
                                    waiters,
                                    last,
                                    match error {
                                        ErrorCode::NoError => Shutdown::Clean,
                                        _ => Shutdown::Failed,
                                    },
                                    0,
                                )?,
                                _ => continue,
                            };
                            progress = Drain::Progress;
                            blocked
                        }
                    };
                    if blocked {
                        break Drain::Blocked;
                    }
                }
            };
            calls.drive(
                conn,
                schedule::Egress::Unchanged,
                &mut self.claims,
                &mut self.fault,
                waiters,
            )?;
            match (drain, &result) {
                (_, Ok(())) => return Ok(()),
                (Drain::Blocked, Err(error)) if error.kind() == Blocked => {
                    return Ok(());
                }
                (Drain::Progress, Err(error)) if error.kind() == Blocked => {
                    result = conn.ingress().resume();
                }
                (_, Err(_)) => return result.map_err(crate::Status::from),
            }
        }
    }

    fn trailers(
        &mut self,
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
        if !self.claims.try_ready(mode)? {
            self.pending = Some(Pending::Trailers { stream, fields });
            return Ok(true);
        }
        let status = match crate::Status::from_owner(fields, Section::Trailing, http) {
            Ok(status) => status,
            Err(status) => return self.reset(calls, conn, waiters, stream, status),
        };
        self.complete(calls, waiters, stream, status)?;
        Ok(false)
    }

    fn head(
        &mut self,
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
        if !self.claims.try_ready(mode)?
            && (mode == calls::ResponseMode::Streaming || matches!(boundary, Boundary::End))
        {
            self.pending = Some(Pending::Head {
                stream,
                fields,
                boundary,
            });
            return Ok(true);
        }
        if matches!(boundary, Boundary::End) {
            let status = match crate::Status::from_owner(fields, Section::Initial, None) {
                Ok(status) => status,
                Err(status) => return self.reset(calls, conn, waiters, stream, status),
            };
            self.complete(calls, waiters, stream, status)?;
            return Ok(false);
        }
        let head = match response::Head::from_owner(fields) {
            Ok(head) => head,
            Err(status) => return self.reset(calls, conn, waiters, stream, status),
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
                self.claims.push_event(
                    target,
                    Ok(Response::Headers { metadata }),
                    None,
                    waiters,
                    &mut self.fault,
                )?;
            }
        }
        Ok(false)
    }

    fn reset(
        &mut self,
        calls: &mut calls::Store<'d>,
        conn: &mut Connection<'d>,
        waiters: &table::Table<'d>,
        stream: stream::Key,
        status: crate::Status,
    ) -> Result<bool, crate::Status> {
        let record = calls
            .records
            .get(stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::ResetUnknown))?;
        let Some(response) = record.response.as_ref() else {
            self.cancel(calls, conn, stream, waiters);
            return Ok(false);
        };
        let mode = response.target.mode();
        if !self.claims.try_ready(mode)? {
            self.pending = Some(Pending::Reset { stream, status });
            return Ok(true);
        }
        self.fail(calls, conn, waiters, stream, status)?;
        Ok(false)
    }

    /// Closed admission keeps the visited prefix complete; cancellation only removes slots.
    fn goaway(
        &mut self,
        calls: &mut calls::Store<'d>,
        conn: &mut Connection<'d>,
        waiters: &table::Table<'d>,
        boundary: stream::Id,
        shutdown: Shutdown,
        next: usize,
    ) -> Result<bool, crate::Status> {
        self.closed = true;
        for index in next..calls.records.capacity() {
            let Some(stream) = calls.records.key_at(index) else {
                continue;
            };
            if matches!(shutdown, Shutdown::Clean) && stream.id() <= boundary {
                continue;
            }
            let Some(response) = calls
                .records
                .get(stream)
                .and_then(|record| record.response.as_ref())
            else {
                continue;
            };
            if !self.claims.try_ready(response.target.mode())? {
                self.pending = Some(Pending::GoAway {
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
            self.fail(
                calls,
                conn,
                waiters,
                stream,
                crate::Status::new(crate::Code::Unavailable, reason),
            )?;
        }
        Ok(false)
    }

    fn complete(
        &mut self,
        calls: &mut calls::Store<'d>,
        waiters: &table::Table<'d>,
        stream: stream::Key,
        status: crate::Status,
    ) -> Result<(), crate::Status> {
        let response = calls
            .finish(stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::TerminalUnknown))?;
        let result = if response.deframer.is_idle() {
            Ok(status)
        } else {
            Err(message::Error::Incomplete.into())
        };
        self.claims
            .publish(waiters, response, result, &mut self.fault)
    }

    fn fail(
        &mut self,
        calls: &mut calls::Store<'d>,
        conn: &mut Connection<'d>,
        waiters: &table::Table<'d>,
        stream: stream::Key,
        status: crate::Status,
    ) -> Result<(), crate::Status> {
        let mut record = calls
            .cancel(conn, stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::ResetUnknown))?;
        let response = record
            .response
            .take()
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::TerminalUnknown))?;
        self.claims
            .publish(waiters, response, Err(status), &mut self.fault)
    }

    pub(in crate::client) fn cancel(
        &mut self,
        calls: &mut calls::Store<'d>,
        conn: &mut Connection<'d>,
        stream: stream::Key,
        waiters: &table::Table<'d>,
    ) -> Option<calls::Target> {
        let record = calls.cancel(conn, stream)?;
        self.claims
            .cancel(record.response, waiters, &mut self.fault)
    }

    fn data(
        &mut self,
        calls: &mut calls::Store<'d>,
        conn: &mut Connection<'d>,
        waiters: &table::Table<'d>,
        stream: stream::Key,
        mut ready: Option<message::Frame<'d>>,
        mut data: event::raw::DataPayload<'d>,
        boundary: Boundary,
    ) -> Result<bool, crate::Status> {
        let blocked = 'data: {
            let response = calls
                .response_mut(stream)
                .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::EventUnknown))?;
            let http = response.http_status;
            let discard = http.is_some() && !response.grpc;
            if discard && matches!(boundary, Boundary::More) {
                break 'data false;
            }
            loop {
                if !self.claims.try_ready(response.target.mode())? {
                    break 'data true;
                }
                if discard {
                    break;
                }
                let message = match ready.take() {
                    Some(message) => message,
                    None => match response.deframer.next(&mut data, self.segments.get()) {
                        Ok(Some(message)) => match message.into_plain() {
                            Ok(message) => message,
                            Err(reason) => {
                                self.fail(
                                    calls,
                                    conn,
                                    waiters,
                                    stream,
                                    crate::Status::new(crate::Code::Internal, reason),
                                )?;
                                break 'data false;
                            }
                        },
                        Ok(None) => break,
                        Err(message::Error::Transfer(segments::Error::SegmentCapacity(cause))) => {
                            break 'data self.storage(
                                calls,
                                conn,
                                waiters,
                                stream,
                                Resource::Segments,
                                cause,
                            )?;
                        }
                        Err(message::Error::Transfer(segments::Error::ChainCapacity(cause))) => {
                            break 'data self.storage(
                                calls,
                                conn,
                                waiters,
                                stream,
                                Resource::Chains,
                                cause,
                            )?;
                        }
                        Err(
                            error @ (message::Error::BadCompressionFlag(_)
                            | message::Error::MessageTooLarge { .. }),
                        ) => {
                            self.fail(calls, conn, waiters, stream, error.into())?;
                            break 'data false;
                        }
                        Err(status) => {
                            let status = crate::Status::from(status);
                            self.cancel(calls, conn, stream, waiters);
                            return Err(status);
                        }
                    },
                };
                if response.target.mode() == calls::ResponseMode::Unary
                    && response.message.is_some()
                {
                    drop(message);
                    self.fail(
                        calls,
                        conn,
                        waiters,
                        stream,
                        crate::Status::new(crate::Code::Unimplemented, Reason::UnaryResponseMany),
                    )?;
                    break 'data false;
                }
                let charge = match self.claims.budget.admit(message.len()) {
                    Ok(budget::Admit::Ready(charge)) => charge,
                    Ok(budget::Admit::Blocked(status)) => {
                        ready = Some(message);
                        if self.claims.budget.can_release(calls.charges()) {
                            break 'data true;
                        }
                        self.fail(calls, conn, waiters, stream, status)?;
                        break 'data false;
                    }
                    Err(status) => {
                        drop(message);
                        self.fail(calls, conn, waiters, stream, status)?;
                        break 'data false;
                    }
                };
                match response.target {
                    calls::Target::Unary(_) => {
                        response.message = Some(calls::Buffered {
                            frame: message,
                            charge,
                        });
                    }
                    calls::Target::Streaming(key) => {
                        if let Err(status) = self.claims.push_event(
                            key,
                            Ok(Response::Message { message }),
                            Some(charge),
                            waiters,
                            &mut self.fault,
                        ) {
                            self.cancel(calls, conn, stream, waiters);
                            return Err(status);
                        }
                    }
                }
                if data.is_empty() {
                    break;
                }
            }
            if matches!(boundary, Boundary::End) {
                if !self.claims.try_ready(response.target.mode())? {
                    break 'data true;
                }
                if let Some(status) = http {
                    self.complete(calls, waiters, stream, crate::Status::from(status))?;
                    break 'data false;
                }
                let record = calls.cancel(conn, stream).ok_or_else(|| {
                    crate::Status::new(crate::Code::Internal, Reason::DataUnknown)
                })?;
                let _ = self
                    .claims
                    .cancel(record.response, waiters, &mut self.fault);
                return Err(crate::Status::new(
                    crate::Code::Internal,
                    Reason::StatusMissing,
                ));
            }
            false
        };
        if blocked {
            self.pending = Some(Pending::Data {
                stream,
                data,
                boundary,
                ready,
            });
        }
        Ok(blocked)
    }

    /// Transfer shortages precede mutation of this destination pool.
    fn storage(
        &mut self,
        calls: &mut calls::Store<'d>,
        conn: &mut Connection<'d>,
        waiters: &table::Table<'d>,
        stream: stream::Key,
        resource: Resource,
        cause: capacity::Shortage,
    ) -> Result<bool, crate::Status> {
        let mut used = segments::Plan {
            segments: 0,
            chains: 0,
        };
        for response in calls.responses() {
            let actual = response.deframer.usage();
            used.segments += actual.segments;
            used.chains += actual.chains;
            if let Some(held) = &response.message {
                let actual = held.frame.usage();
                used.segments += actual.segments;
                used.chains += actual.chains;
            }
        }
        let cap = self.segments.get().capacity();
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
            return Ok(true);
        }
        self.fail(
            calls,
            conn,
            waiters,
            stream,
            message::Error::Transfer(error).into(),
        )?;
        Ok(false)
    }
}

pub(in crate::client) struct Delivery<T> {
    value: Result<T, crate::Status>,
    charge: Option<budget::Charge>,
}

enum Completion {
    Pending,
    Ready(key::Handle<ReadyTag>),
}

pub(in crate::client) enum ReadyTag {}

type Unary<'a, 'd> = slab::raw::Occupied<'a, Delivery<UnaryResult<'d>>, ReadyTag>;

enum Stream {
    Empty,
    Open {
        head: key::Handle<EventTag>,
        tail: Tail,
    },
}

#[derive(Clone, Copy)]
enum Tail {
    Open(key::Handle<EventTag>),
    Closed,
}

#[derive(Debug)]
pub(crate) enum EventTag {}

const _: () = assert!(size_of::<Stream>() <= 2 * size_of::<Option<key::Handle<EventTag>>>());

pub(in crate::client) struct Node<'d> {
    delivery: Delivery<Response<'d>>,
    next: Option<key::Handle<EventTag>>,
}

#[derive(Debug)]
pub(crate) enum Error {
    Completion(mem::Rejected<key::Handle<UnaryTag>, key::Observation<{ u32::MAX }, Infallible>>),
    Duplicate(usize),
    Ready(usize),
    Stream(mem::Rejected<key::Handle<StreamTag>, key::Observation<{ u32::MAX }, Infallible>>),
    Closed { key: key::Handle<StreamTag> },
    Event(mem::Rejected<key::Handle<EventTag>, key::Observation<{ u32::MAX }, Infallible>>),
    Link(mem::Rejected<key::Handle<EventTag>, key::Observation<{ u32::MAX }, Infallible>>),
    UnaryCapacity(slab::Vacancy),
    StreamCapacity(slab::Vacancy),
    ReadyCapacity(slab::Vacancy),
    EventCapacity(slab::Vacancy),
}

pub(in crate::client) struct Claims<'d> {
    completions: slab::Store<Completion, UnaryTag>,
    ready: slab::Store<Delivery<UnaryResult<'d>>, ReadyTag>,
    streams: slab::Store<Stream, StreamTag>,
    events: slab::Store<Node<'d>, EventTag>,
    offset: usize,
    pub(in crate::client) budget: budget::Budget,
}

impl<'d> Claims<'d> {
    fn try_new(limits: config::Limits) -> Result<Self, alloc::Error> {
        let input = limits.input();
        Ok(Self {
            completions: slab::Store::<_, UnaryTag>::try_new(limits.unary_count())?,
            ready: slab::Store::<_, ReadyTag>::try_new(input.done_count())?,
            streams: slab::Store::<_, StreamTag>::try_new(limits.call_count())?,
            events: slab::Store::<_, EventTag>::try_new(input.event_count())?,
            offset: limits.unary_count().get(),
            budget: budget::Budget::new(input.bytes(), input.owner_count().get()),
        })
    }

    pub(in crate::client) fn cancel_unary(&mut self, key: UnaryKey, fault: &mut Fault) -> Cancel {
        let Some(claim) = self.completions.remove(key.0) else {
            return Cancel::Missing;
        };
        let charge = match claim {
            Completion::Pending => None,
            Completion::Ready(ready) => {
                let mut value = match slab::raw::Occupied::try_new(&mut self.ready, ready) {
                    Ok(value) => value,
                    Err(_) => {
                        fault.store(crate::Status::claim(Error::Ready(ready.index() as usize)));
                        return Cancel::Missing;
                    }
                };
                let charge = value.get_mut().charge.take();
                value.discard();
                charge
            }
        };
        fault.release(&mut self.budget, charge);
        Cancel::Complete(key.slot())
    }

    pub(in crate::client) fn cancel_feed(&mut self, key: StreamKey, fault: &mut Fault) -> Cancel {
        let Some(stream) = self.streams.remove(key.0) else {
            return Cancel::Missing;
        };
        let mut next = match stream {
            Stream::Empty => None,
            Stream::Open { head, .. } => Some(head),
        };
        while let Some(key) = next {
            let mut node = match slab::raw::Occupied::try_new(&mut self.events, key) {
                Ok(node) => node,
                Err(cause) => {
                    fault.store(crate::Status::claim(Error::Event(cause)));
                    return Cancel::Missing;
                }
            };
            next = node.get().next;
            fault.release(&mut self.budget, node.get_mut().delivery.charge.take());
            node.discard();
        }
        Cancel::Complete(key.slot(self.offset))
    }

    pub(in crate::client) fn release(
        &mut self,
        target: calls::Target,
        fault: &mut Fault,
    ) -> Cancel {
        match target {
            calls::Target::Unary(key) => self.cancel_unary(key, fault),
            calls::Target::Streaming(key) => self.cancel_feed(key, fault),
        }
    }

    pub(in crate::client) fn cancel(
        &mut self,
        response: Option<calls::Response<'d>>,
        waiters: &table::Table<'d>,
        fault: &mut Fault,
    ) -> Option<calls::Target> {
        let response = response?;
        let calls::Response {
            target,
            metadata,
            deframer,
            message,
            ..
        } = response;
        fault.release(&mut self.budget, message.map(|buffered| buffered.charge));
        let cancel = self.release(target, fault);
        drop(metadata);
        drop(deframer);
        if let Cancel::Complete(slot) = cancel {
            // SAFETY: the original Shared lends this Claims owner's fixed completion table.
            unsafe {
                table::Table::wake_one(depot::raw::Proof::new((
                    waiters,
                    bounded::raw::U32::<0, { u32::MAX - 1 }>::from_proven(slot.index() as u32)
                        .into(),
                )));
            }
        }
        Some(target)
    }

    pub(in crate::client) fn try_ready(
        &self,
        mode: calls::ResponseMode,
    ) -> Result<bool, crate::Status> {
        let result = match mode {
            calls::ResponseMode::Unary => self.ready.try_ready(),
            calls::ResponseMode::Streaming => self.events.try_ready(),
        };
        match result {
            Ok(()) => Ok(true),
            Err(slab::Vacancy::Full) => Ok(false),
            Err(cause @ slab::Vacancy::IdentityExhausted) => {
                Err(crate::Status::claim(match mode {
                    calls::ResponseMode::Unary => Error::ReadyCapacity(cause),
                    calls::ResponseMode::Streaming => Error::EventCapacity(cause),
                }))
            }
        }
    }

    fn push_unary(
        &mut self,
        key: UnaryKey,
        value: Result<UnaryResult<'d>, crate::Status>,
        charge: Option<budget::Charge>,
        waiters: &table::Table<'d>,
        fault: &mut Fault,
    ) -> Result<(), crate::Status> {
        let claims = &mut self.completions;
        let ready = &mut self.ready;
        let budget = &mut self.budget;
        let claim = match slab::raw::Occupied::try_new(claims, key.0) {
            Ok(claim) => claim.into_mut(),
            Err(cause) => {
                drop(value);
                return Err(fault.reject(budget, Error::Completion(cause), charge));
            }
        };
        if matches!(claim, Completion::Ready(_)) {
            drop(value);
            return Err(fault.reject(budget, Error::Duplicate(key.0.index() as usize), charge));
        }
        let slot = match slab::raw::Vacant::try_new(ready) {
            Ok(slot) => slot,
            Err(cause) => {
                drop(value);
                return Err(fault.reject(budget, Error::ReadyCapacity(cause), charge));
            }
        };
        let ready = slot.insert(Delivery { value, charge });
        *claim = Completion::Ready(ready);
        let slot = key.slot();
        // SAFETY: the original Shared lends this Claims owner's fixed completion table.
        unsafe {
            table::Table::wake_one(depot::raw::Proof::new((
                waiters,
                bounded::raw::U32::<0, { u32::MAX - 1 }>::from_proven(slot.index() as u32).into(),
            )));
        }
        Ok(())
    }

    fn push_event(
        &mut self,
        key: StreamKey,
        value: Result<Response<'d>, crate::Status>,
        charge: Option<budget::Charge>,
        waiters: &table::Table<'d>,
        fault: &mut Fault,
    ) -> Result<(), crate::Status> {
        let Self {
            streams,
            events,
            budget,
            ..
        } = self;
        let stream = match slab::raw::Occupied::try_new(streams, key.0) {
            Ok(stream) => stream.into_mut(),
            Err(cause) => {
                drop(value);
                return Err(fault.reject(budget, Error::Stream(cause), charge));
            }
        };
        let tail = match &*stream {
            Stream::Empty => None,
            Stream::Open {
                tail: Tail::Open(tail),
                ..
            } => Some(*tail),
            Stream::Open {
                tail: Tail::Closed, ..
            } => {
                drop(value);
                return Err(fault.reject(budget, Error::Closed { key: key.0 }, charge));
            }
        };
        let slot = match slab::raw::Vacant::try_new(events) {
            Ok(slot) => slot,
            Err(cause) => {
                drop(value);
                return Err(fault.reject(budget, Error::EventCapacity(cause), charge));
            }
        };
        let node = Node {
            delivery: Delivery { value, charge },
            next: None,
        };
        let closed = match &node.delivery.value {
            Err(_) | Ok(Response::Trailers { .. }) => true,
            Ok(Response::Headers { .. } | Response::Message { .. }) => false,
        };
        let ready = if let Some(tail) = tail {
            let (slot, mut previous) = match slot.try_split(tail) {
                Ok(entries) => entries,
                Err(cause) => {
                    let Delivery { value, charge } = node.delivery;
                    drop(value);
                    return Err(fault.reject(budget, Error::Link(cause), charge));
                }
            };
            let ready = slot.insert(node);
            previous.get_mut().next = Some(ready);
            ready
        } else {
            slot.insert(node)
        };
        let terminal = if closed {
            Tail::Closed
        } else {
            Tail::Open(ready)
        };
        match stream {
            stream @ Stream::Empty => {
                *stream = Stream::Open {
                    head: ready,
                    tail: terminal,
                };
            }
            Stream::Open { tail, .. } => *tail = terminal,
        }
        let slot = key.slot(self.offset);
        // SAFETY: the original Shared lends this Claims owner's fixed completion table.
        unsafe {
            table::Table::wake_one(depot::raw::Proof::new((
                waiters,
                bounded::raw::U32::<0, { u32::MAX - 1 }>::from_proven(slot.index() as u32).into(),
            )));
        }
        Ok(())
    }

    fn publish(
        &mut self,
        waiters: &table::Table<'d>,
        response: calls::Response<'d>,
        result: Result<crate::Status, crate::Status>,
        fault: &mut Fault,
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
                    Ok(status) => Ok(UnaryResult {
                        metadata,
                        message,
                        status,
                    }),
                    Err(status) => Err(status),
                };
                self.push_unary(target, value, charge, waiters, fault)?;
            }
            calls::Target::Streaming(target) => {
                let value = match result {
                    Ok(status) => Ok(Response::Trailers { status }),
                    Err(status) => Err(status),
                };
                self.push_event(target, value, charge, waiters, fault)?;
            }
        }
        Ok(())
    }
}

impl<'d> Ticket<'d> for UnaryKey {
    type Ready<'a>
        = Unary<'a, 'd>
    where
        'd: 'a;

    fn reserve(claims: &mut Claims<'d>) -> Result<(Self, calls::Target), crate::Status> {
        let slot = slab::raw::Vacant::try_new(&mut claims.completions)
            .map_err(|cause| crate::Status::claim(Error::UnaryCapacity(cause)))?;
        let key = Self(slot.insert(Completion::Pending));
        Ok((key, calls::Target::Unary(key)))
    }

    fn poll<'a>(
        self,
        claims: &'a mut Claims<'d>,
        fault: &mut Fault,
    ) -> Result<Progress<Self::Ready<'a>>, crate::Status> {
        let claim = slab::raw::Occupied::try_new(&mut claims.completions, self.0)
            .map_err(|cause| crate::Status::claim(Error::Completion(cause)))?;
        let ready = match claim.get() {
            Completion::Pending => return Ok(Progress::Pending(self.slot())),
            Completion::Ready(ready) => *ready,
        };
        let mut ready = slab::raw::Occupied::try_new(&mut claims.ready, ready)
            .map_err(|_| crate::Status::claim(Error::Ready(ready.index() as usize)))?;
        claim.remove();
        fault.release(&mut claims.budget, ready.get_mut().charge.take());
        if let Some(error) = fault.take() {
            let status = error.take().0;
            ready.discard();
            return Err(status);
        }
        Ok(Progress::Ready(ready))
    }
}

impl<'d> Consume<'d> for UnaryKey {
    type Output = UnaryResult<'d>;

    fn consume(
        mut ready: Self::Ready<'_>,
        call: &mut Option<(stream::Key, Self)>,
        _: (),
    ) -> Result<Self::Output, crate::Status> {
        // SAFETY: poll consumed the charge. The value is the only remaining
        // owner; it transfers once before retiring the same exclusive slot.
        let value = unsafe { ptr::read(&raw const ready.get_mut().value) };
        unsafe { ready.release() };
        if value.is_ok() {
            *call = None;
        }
        value
    }
}

impl<'a, 'd, D: crate::Codec> Consume<'d, &'a mut D> for UnaryKey {
    type Output = D::Owned<'d>;

    fn consume(
        mut ready: Self::Ready<'_>,
        call: &mut Option<(stream::Key, Self)>,
        codec: &'a mut D,
    ) -> Result<Self::Output, crate::Status> {
        let value = match &mut ready.get_mut().value {
            Ok(value) => value,
            Err(status) => {
                // SAFETY: this queued error is the refunded slot's sole owner.
                let status = unsafe { ptr::read(status) };
                unsafe { ready.release() };
                return Err(status);
            }
        };
        *call = None;
        let frame = value.take_payload();
        ready.discard();
        match frame {
            Ok(frame) => codec.decode_frame(frame),
            Err(status) => Err(status),
        }
    }
}

impl<'d> Ticket<'d> for StreamKey {
    type Ready<'a>
        = slab::raw::Occupied<'a, Node<'d>, EventTag>
    where
        'd: 'a;

    fn reserve(claims: &mut Claims<'d>) -> Result<(Self, calls::Target), crate::Status> {
        let slot = slab::raw::Vacant::try_new(&mut claims.streams)
            .map_err(|cause| crate::Status::claim(Error::StreamCapacity(cause)))?;
        let key = Self(slot.insert(Stream::Empty));
        Ok((key, calls::Target::Streaming(key)))
    }

    fn poll<'a>(
        self,
        claims: &'a mut Claims<'d>,
        fault: &mut Fault,
    ) -> Result<Progress<Self::Ready<'a>>, crate::Status> {
        let Claims {
            streams,
            events,
            offset,
            ..
        } = claims;
        let mut stream = slab::raw::Occupied::try_new(streams, self.0)
            .map_err(|cause| crate::Status::claim(Error::Stream(cause)))?;
        let (head, tail) = match stream.get() {
            Stream::Empty => return Ok(Progress::Pending(self.slot(*offset))),
            Stream::Open { head, tail } => (*head, *tail),
        };
        let mut node = slab::raw::Occupied::try_new(events, head)
            .map_err(|cause| crate::Status::claim(Error::Event(cause)))?;
        match (node.get().next, tail) {
            (Some(head), tail) => *stream.get_mut() = Stream::Open { head, tail },
            (None, Tail::Open(_)) => *stream.get_mut() = Stream::Empty,
            (None, Tail::Closed) => {
                stream.remove();
            }
        }
        fault.release(&mut claims.budget, node.get_mut().delivery.charge.take());
        if let Some(error) = fault.take() {
            let status = error.take().0;
            node.discard();
            return Err(status);
        }
        Ok(Progress::Ready(node))
    }
}

impl<'d> Consume<'d> for StreamKey {
    type Output = Response<'d>;

    fn consume(
        mut node: Self::Ready<'_>,
        _: &mut Option<(stream::Key, Self)>,
        _: (),
    ) -> Result<Self::Output, crate::Status> {
        // SAFETY: poll consumed the charge and detached this node from its
        // stream. Copy next owns nothing; value transfers before slot retirement.
        let value = unsafe { ptr::read(&raw const node.get_mut().delivery.value) };
        unsafe { node.release() };
        value
    }
}
