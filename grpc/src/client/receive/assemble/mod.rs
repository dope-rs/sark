use dope::core::driver::schedule::ready::wake::table;
use o3::{
    alloc,
    buffer::{
        resident, segments,
        storage::{NonEmpty, Shared},
    },
    depot::{self, queue::indexed::lanes::entry},
    mem,
};
use sark_core::manifold::{client::event::Shutdown, schedule::LANES, stream::Boundary};
use sark_h2::{conn::event, stream};

use crate::client::receive::claims::{Claims, Fault};
use crate::client::receive::sealed::slot;
use crate::{
    Reason, Retained,
    client::{Connection, config, state::calls},
    message,
};

mod head;
pub(in crate::client) mod sealed;

pub(in crate::client) struct Assembler<'d> {
    pub(in crate::client) segments:
        mem::raw::Owner<segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>>,
    pub(in crate::client) claims: Claims<'d>,
    pub(in crate::client) pending: Option<Pending<'d>>,
    pub(in crate::client) fault: Fault,
    pub(in crate::client) end: End,
}

pub(in crate::client) enum End {
    Open,
    Clean(stream::Id),
    Failed(Option<stream::Id>),
}

impl End {
    pub(super) fn reason(&self, id: stream::Id) -> Option<Reason> {
        match self {
            Self::Clean(last) | Self::Failed(Some(last)) if id > *last => {
                Some(Reason::ShutdownPending)
            }
            Self::Failed(_) => Some(Reason::ShutdownFailed),
            _ => None,
        }
    }
}

pub(in crate::client) enum Pending<'d> {
    Head {
        stream: stream::Key,
        fields: Retained,
        boundary: Boundary,
    },
    Trailers {
        stream: stream::Key,
        fields: Retained,
    },
    Data {
        stream: stream::Key,
        data: event::raw::DataPayload<'d>,
        boundary: Boundary,
    },
    Reset {
        stream: stream::Key,
        status: crate::Status,
    },
}

impl Pending<'_> {
    fn stream(&self) -> stream::Key {
        match self {
            Self::Head { stream, .. }
            | Self::Trailers { stream, .. }
            | Self::Data { stream, .. }
            | Self::Reset { stream, .. } => *stream,
        }
    }
}

enum Failure {
    Reject(crate::Status),
    Cancel(crate::Status),
    Input(crate::Status),
}

impl From<crate::Status> for Failure {
    fn from(status: crate::Status) -> Self {
        Self::Input(status)
    }
}

impl Failure {
    fn finish<'d>(
        self,
        input: &mut Assembler<'d>,
        calls: &mut calls::Store<'d>,
        conn: &mut Connection<'d>,
        waiters: &table::Table<'d>,
        stream: stream::Key,
    ) -> Result<bool, crate::Status> {
        match self {
            Self::Reject(status) => input.fail(calls, conn, waiters, stream, status)?,
            Self::Cancel(status) => {
                let entry = calls.records.entry(stream).ok_or_else(unknown_event)?;
                input.cancel(entry.into_inner(), &calls.requests, conn, waiters);
                return Err(status);
            }
            Self::Input(status) => return Err(status),
        }
        Ok(false)
    }
}

struct Admission<'a, 'd> {
    entry: entry::raw::Slot<'a, stream::Key, calls::Record<'d>, LANES, true>,
    requests: &'a depot::raw::Arena<calls::Pending>,
    ready: bool,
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
            end: End::Open,
        })
    }

    pub(in crate::client) fn disconnect(
        &mut self,
        calls: &mut calls::Store<'d>,
    ) -> Option<crate::Status> {
        self.pending = None;
        self.end = End::Open;
        if !calls.records.is_empty() {
            for index in 0..calls.records.capacity() {
                if let Some(mut slot) = calls.records.entry_at_mut(index)
                    && let Some(response) = &mut slot.get_mut().response
                    && let Some(message) = response.message.take()
                {
                    self.fault
                        .release(&mut self.claims.budget, Some(message.charge));
                }
            }
        }
        self.fault.take().map(|error| error.take().0)
    }

    /// Releases only this stream's pending event before its call is retired.
    pub(in crate::client) fn discard(&mut self, stream: stream::Key) {
        let matches = self.pending.as_ref().map(Pending::stream) == Some(stream);
        if matches {
            self.pending = None;
        }
    }

    fn admission<'a>(
        &self,
        calls: &'a mut calls::Store<'d>,
        stream: stream::Key,
        missing: Reason,
    ) -> Result<Admission<'a, 'd>, crate::Status> {
        let mut entry = calls
            .records
            .entry(stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, missing))?
            .into_inner();
        let ready = match &entry.get_mut().response {
            Some(response) => self.claims.try_ready(response.target.mode())?,
            None => true,
        };
        Ok(Admission {
            entry,
            ready,
            requests: &calls.requests,
        })
    }

    fn reset(
        &mut self,
        grant: Admission<'_, 'd>,
        conn: &mut Connection<'d>,
        waiters: &table::Table<'d>,
        status: crate::Status,
    ) -> Result<bool, crate::Status> {
        let Admission {
            mut entry,
            requests,
            ready,
        } = grant;
        if entry.get_mut().response.is_none() {
            calls::cancel(entry, requests, conn);
            return Ok(false);
        }
        if !ready {
            self.pending = Some(Pending::Reset {
                stream: entry.key(),
                status,
            });
            return Ok(true);
        }
        self.reject(entry, requests, conn, waiters, status)?;
        Ok(false)
    }

    fn goaway(
        &mut self,
        calls: &mut calls::Store<'d>,
        conn: &mut Connection<'d>,
        waiters: &table::Table<'d>,
        boundary: stream::Id,
        shutdown: Shutdown,
    ) -> Result<(), crate::Status> {
        let last = match self.end {
            End::Open => None,
            End::Clean(last) => Some(last),
            End::Failed(_) => return Ok(()),
        };
        self.end = match shutdown {
            Shutdown::Clean if last.is_some_and(|last| last <= boundary) => return Ok(()),
            Shutdown::Clean => End::Clean(boundary),
            Shutdown::Failed => End::Failed(last),
        };
        for index in 0..calls.records.capacity() {
            let Some(mut entry) = calls.records.entry_at_mut(index) else {
                continue;
            };
            let Some(reason) = self.end.reason(entry.key().id()) else {
                continue;
            };
            if entry.get_mut().response.is_none() {
                continue;
            }
            let reply =
                calls::cancel(entry.into_inner(), &calls.requests, conn).ok_or_else(|| {
                    crate::Status::new(crate::Code::Internal, Reason::TerminalUnknown)
                })?;
            self.fault
                .release(&mut self.claims.budget, reply.message.map(|msg| msg.charge));
            self.claims.shutdown(reply.target, reason)?;
            let index = match reply.target {
                calls::Target::Unary(key) => key.slot(),
                calls::Target::Streaming(key) => key.slot(self.claims.offset),
            };
            slot(waiters, index).wake();
        }
        Ok(())
    }

    fn complete(
        &mut self,
        entry: entry::raw::Slot<'_, stream::Key, calls::Record<'d>, LANES, true>,
        waiters: &table::Table<'d>,
        status: crate::Status,
    ) -> Result<(), crate::Status> {
        let response = calls::finish(entry)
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
        let entry = calls
            .records
            .entry(stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::ResetUnknown))?;
        self.reject(entry.into_inner(), &calls.requests, conn, waiters, status)
    }

    fn reject(
        &mut self,
        entry: entry::raw::Slot<'_, stream::Key, calls::Record<'d>, LANES, true>,
        requests: &depot::raw::Arena<calls::Pending>,
        conn: &mut Connection<'d>,
        waiters: &table::Table<'d>,
        status: crate::Status,
    ) -> Result<(), crate::Status> {
        let response = calls::cancel(entry, requests, conn)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::TerminalUnknown))?;
        self.claims
            .publish(waiters, response, Err(status), &mut self.fault)
    }

    pub(in crate::client) fn cancel(
        &mut self,
        entry: entry::raw::Slot<'_, stream::Key, calls::Record<'d>, LANES, true>,
        requests: &depot::raw::Arena<calls::Pending>,
        conn: &mut Connection<'d>,
        waiters: &table::Table<'d>,
    ) -> Option<calls::Target> {
        let response = calls::cancel(entry, requests, conn);
        self.claims.cancel(response, waiters, &mut self.fault)
    }
}

fn unknown_event() -> crate::Status {
    crate::Status::new(crate::Code::Internal, Reason::EventUnknown)
}
