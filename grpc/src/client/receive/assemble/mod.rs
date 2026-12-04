use std::{mem::size_of, ptr, task::Poll};

use dope::core::driver::schedule::ready::wake::table;
use o3::{
    alloc,
    buffer::{
        resident, segments,
        storage::{NonEmpty, Shared},
    },
    mem,
};
use sark_core::manifold::{
    client::event::{Classify as _, Error::Blocked, Shutdown},
    schedule,
    stream::Boundary,
};
use sark_h2::{
    conn::event::{self, Event},
    frame::numbers::ErrorCode,
    stream,
};

use crate::client::receive::claims::{Claims, Fault};
use crate::{
    Reason,
    client::{Connection, config, state::calls},
    message,
    protocol::section,
};

mod data;
mod head;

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

    pub(in crate::client) fn drive<I>(
        &mut self,
        calls: &mut calls::Store<'d>,
        conn: &mut Connection<'d>,
        source: &mut I,
        waiters: &table::Table<'d>,
    ) -> Result<(), crate::Status>
    where
        I: Iterator<Item = Shared<resident::State<'d>>>,
    {
        if let Some(error) = self.fault.take() {
            return Err(error.take().0);
        }
        let mut result = if self.pending.is_some() {
            Ok(Poll::Ready(()))
        } else {
            conn.ingress().ingest_from(source)
        };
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
                            } => head::ingest(self, calls, conn, waiters, stream, fields, boundary),
                            Pending::Trailers { stream, fields } => {
                                head::trailers(self, calls, conn, waiters, stream, fields)
                            }
                            Pending::Data {
                                stream,
                                data,
                                boundary,
                                ready,
                            } => data::ingest(
                                self, calls, conn, waiters, stream, ready, data, boundary,
                            ),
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
                            let Some(mut event) = conn.next() else {
                                if matches!(result, Ok(Poll::Ready(()))) {
                                    result = conn.ingress().ingest_from(source);
                                    progress = Drain::Idle;
                                    continue;
                                }
                                break progress;
                            };
                            let blocked = match unsafe { event.get_mut() } {
                                Event::Head {
                                    stream_id: stream,
                                    head,
                                    boundary,
                                } => {
                                    let (stream, boundary) = (*stream, *boundary);
                                    let head = unsafe { ptr::read(head) };
                                    let conn = unsafe { event.finish::<false>(None) };
                                    let (fields, select, _) = head.into_parts();
                                    let () = select.into_inner();
                                    head::ingest(
                                        self, calls, conn, waiters, stream, fields, boundary,
                                    )?
                                }
                                Event::Trailers {
                                    stream_id: stream,
                                    head,
                                    boundary,
                                } => {
                                    let (stream, boundary) = (*stream, *boundary);
                                    let head = unsafe { ptr::read(head) };
                                    let conn = unsafe { event.finish::<false>(None) };
                                    let (fields, select, ()) = head.into_parts();
                                    let () = select.into_inner();
                                    if matches!(boundary, Boundary::More) {
                                        return Err(crate::Status::new(
                                            crate::Code::Internal,
                                            Reason::TrailersWithoutEnd,
                                        ));
                                    }
                                    head::trailers(self, calls, conn, waiters, stream, fields)?
                                }
                                Event::Data {
                                    stream_id: stream,
                                    data,
                                    boundary,
                                } => {
                                    let (stream, boundary) = (*stream, *boundary);
                                    let data = unsafe { ptr::read(data) };
                                    let conn = unsafe { event.finish::<false>(None) };
                                    data::ingest(
                                        self, calls, conn, waiters, stream, None, data, boundary,
                                    )?
                                }
                                Event::StreamReset {
                                    stream_id: stream,
                                    error,
                                    ..
                                } => {
                                    let (stream, error) = (*stream, *error);
                                    let conn = event.discard();
                                    self.reset(
                                        calls,
                                        conn,
                                        waiters,
                                        stream,
                                        crate::Status::reset(error.reason()),
                                    )?
                                }
                                Event::GoAway {
                                    last_stream_id: last,
                                    error,
                                    debug,
                                } => {
                                    let (last, error) = (*last, *error);
                                    let debug = unsafe { ptr::read(debug) };
                                    let conn = unsafe { event.finish::<false>(None) };
                                    let blocked = self.goaway(
                                        calls,
                                        conn,
                                        waiters,
                                        last,
                                        match error {
                                            ErrorCode::NoError => Shutdown::Clean,
                                            _ => Shutdown::Failed,
                                        },
                                        0,
                                    );
                                    drop(debug);
                                    blocked?
                                }
                                _ => {
                                    event.discard();
                                    continue;
                                }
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
                (_, Ok(_)) => return Ok(()),
                (Drain::Blocked, Err(error)) if error.kind() == Blocked => {
                    return Ok(());
                }
                (Drain::Progress, Err(error)) if error.kind() == Blocked => {
                    result = conn.ingress().ingest_from(source);
                }
                (_, Err(_)) => return result.map(|_| ()).map_err(crate::Status::from),
            }
        }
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
}
