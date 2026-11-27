use std::ops::ControlFlow;

use o3::{
    alloc,
    buffer::storage,
    depot::{capacity, queue::pool, raw::Project as _},
};
use sark_core::manifold::{
    self,
    raw::Key as _,
    schedule, server,
    stream::{self, Write as _},
};

use crate::{
    message,
    protocol::{response, trailer},
    server::call::credits,
};

pub(in crate::server) mod draft;
pub(in crate::server) mod driver;
use crate::server::runtime::run::Fault;
mod pending;

pub(super) enum Error<E> {
    Write(E),
    Fault(Fault),
}

/// Capacity returned by one committed output transition.
#[derive(Default)]
pub(in crate::server) struct Release {
    pub(super) prepared: bool,
    pub(super) output: bool,
}

pub(in crate::server) struct Store {
    lanes: pool::Lanes<storage::Shared, pending::State>,
    credits: credits::Ledger,
    wire_limit: usize,
    message_limit: capacity::Count,
}

impl Store {
    pub(in crate::server) fn try_new(
        calls: capacity::Count,
        messages: capacity::Count,
        bytes: usize,
        limit: capacity::Count,
    ) -> Result<Self, alloc::Error> {
        let plan = pool::Plan::from_counts(messages, calls);
        Ok(Self {
            lanes: pool::Lanes::try_new(plan)?,
            credits: credits::Ledger::default(),
            wire_limit: bytes,
            message_limit: limit,
        })
    }

    // The caller has selected this store's live call key.
    pub(super) unsafe fn has_pending<K: manifold::raw::Key>(&self, key: K) -> bool {
        let lane = unsafe { (&self.lanes).project(key.slot()) };
        lane.state().pending.is_some()
    }

    /// # Safety
    /// Key is admitted in this connection's unchanged call and output row extent.
    pub(super) unsafe fn remove<'d, S: server::Connection<'d, Output = storage::Shared>>(
        &mut self,
        key: S::Key,
        conn: &mut S,
    ) -> Result<Release, Fault> {
        unsafe { self.replace(key, conn, None) }.map(|(released, _)| released)
    }

    /// # Safety
    /// Key is admitted in this connection's unchanged call and output row extent.
    pub(super) unsafe fn fail<'d, S: server::Connection<'d, Output = storage::Shared>>(
        &mut self,
        key: S::Key,
        conn: &mut S,
        status: crate::Status,
    ) -> Result<(Release, bool), Fault> {
        let trailer = pending::Trailer::new(status, crate::metadata::Metadata::new())
            .map_err(Fault::Response)?;
        unsafe { self.replace(key, conn, Some(trailer)) }
    }

    unsafe fn replace<'d, S: server::Connection<'d, Output = storage::Shared>>(
        &mut self,
        key: S::Key,
        conn: &mut S,
        trailer: Option<pending::Trailer>,
    ) -> Result<(Release, bool), Fault> {
        let Self { lanes, credits, .. } = self;
        // SAFETY: the caller retains this store's admitted key.
        let mut lane = unsafe { lanes.project(key.slot()) };
        let empty = lane.is_empty();
        let state = lane.state_mut();
        let bytes = state.charge.amount();
        let pending = match state.pending.as_ref() {
            Some(pending) => Some(pending),
            None if empty && bytes == 0 => None,
            None => return Err(Fault::Accounting),
        };
        let output = trailer.and_then(|trailer| pending::Pending::failed(pending, trailer));
        let retained = output.is_some();
        let released = Release {
            prepared: pending
                .is_some_and(|pending| matches!(pending.phase, pending::Phase::Prepared(_))),
            output: !empty || bytes != 0,
        };
        let release = credits
            .shrink(&mut state.charge, bytes)
            .map_err(Fault::Credit)?;
        if released.prepared {
            stream::Write::discard(&mut conn.writer(key));
        }
        release.commit();
        lane.clear();
        lane.state_mut().pending = output;
        Ok((released, retained))
    }

    pub(super) fn is_quiescent(&self) -> bool {
        self.credits.used() == 0 && self.lanes.available() == self.lanes.capacity()
    }

    /// # Safety
    /// Key is admitted in this connection's unchanged call and output row extent.
    pub(super) unsafe fn control<'d, S>(
        &mut self,
        key: S::Key,
        conn: &mut S,
        released: &mut bool,
    ) -> Result<schedule::DataTurn<S::Block>, Error<S::Error>>
    where
        S: server::Connection<'d, Output = storage::Shared>,
    {
        // SAFETY: the caller retains this store's admitted key.
        let mut lane = unsafe { (&mut self.lanes).project(key.slot()) };
        let ready = !lane.is_empty();
        let current = lane
            .state_mut()
            .pending
            .as_mut()
            .ok_or(Error::Fault(Fault::Protocol))?;
        let mut writer = conn.writer(key);
        let (boundary, control) = match &current.phase {
            pending::Phase::Head(metadata) => {
                let boundary = stream::Boundary::More;
                let control = writer
                    .headers(response::Fields::new(metadata), boundary)
                    .map_err(Error::Write)?;
                (boundary, control)
            }
            pending::Phase::Body { offset: _ } => {
                if ready {
                    return Err(Error::Fault(Fault::Protocol));
                }
                let trailing = current
                    .trailer
                    .as_ref()
                    .ok_or(Error::Fault(Fault::Protocol))?;
                let fields = trailer::Fields::from_lengths(
                    &trailing.status,
                    &trailing.metadata,
                    trailing.lengths,
                );
                let boundary = stream::Boundary::End;
                (
                    boundary,
                    writer.headers(fields, boundary).map_err(Error::Write)?,
                )
            }
            pending::Phase::Prepared(boundary) => {
                match writer.commit().map_err(Error::Write)? {
                    ControlFlow::Continue(()) => *released = true,
                    ControlFlow::Break(block) => {
                        return Ok(schedule::DataTurn::Blocked(block));
                    }
                }
                (*boundary, stream::Control::Written)
            }
        };
        Ok(match control {
            stream::Control::Written => match boundary {
                stream::Boundary::More => {
                    current.phase = pending::Phase::Body { offset: 0 };
                    match current.body(ready) {
                        Some(next) => schedule::DataTurn::Progress(next),
                        None => schedule::DataTurn::Idle,
                    }
                }
                stream::Boundary::End => schedule::DataTurn::Complete,
            },
            stream::Control::Prepared(block) => {
                current.phase = pending::Phase::Prepared(boundary);
                schedule::DataTurn::Blocked(block)
            }
            stream::Control::Blocked(block) => schedule::DataTurn::Blocked(block),
        })
    }

    /// # Safety
    /// Key is admitted in this connection's unchanged call and output row extent.
    pub(super) unsafe fn data<'d, S>(
        &mut self,
        key: S::Key,
        conn: &mut S,
        released: &mut bool,
    ) -> Result<schedule::DataTurn<S::Block>, Error<S::Error>>
    where
        S: server::Connection<'d, Output = storage::Shared>,
    {
        let Self { lanes, credits, .. } = self;
        // SAFETY: the caller retains this store's admitted key.
        let mut lane = unsafe { lanes.project(key.slot()) };
        let ready = lane.count().get() > 1;
        let mut front = lane.front_mut().ok_or(Error::Fault(Fault::Protocol))?;
        let (payload, state) = front.parts_mut();
        let current = state
            .pending
            .as_mut()
            .ok_or(Error::Fault(Fault::Accounting))?;
        let offset = match &mut current.phase {
            pending::Phase::Body { offset } => offset,
            pending::Phase::Head(_) | pending::Phase::Prepared(_) => {
                return Err(Error::Fault(Fault::Protocol));
            }
        };
        let header = message::Frame::header(message::Compression::Plain, payload.len() as u32);
        let len = payload.len() + message::HEADER_LEN;
        let mut writer = conn.writer(key);
        let written = match writer
            .data(&header, payload, *offset, stream::Boundary::More)
            .map_err(Error::Write)?
        {
            stream::Data::Written(written) => written.get(),
            stream::Data::Blocked(block) => return Ok(schedule::DataTurn::Blocked(block)),
        };
        let pos = offset
            .checked_add(written)
            .ok_or(Error::Fault(Fault::Accounting))?;
        if pos > len {
            return Err(Error::Fault(Fault::Protocol));
        }
        let release = credits
            .shrink(&mut state.charge, written)
            .map_err(|error| Error::Fault(Fault::Credit(error)))?;
        *offset = if pos == len { 0 } else { pos };
        release.commit();
        *released = true;
        if pos == len {
            let next = match current.body(ready) {
                Some(next) => schedule::DataTurn::Progress(next),
                None => schedule::DataTurn::Idle,
            };
            front.pop();
            return Ok(next);
        }
        Ok(schedule::DataTurn::Progress(schedule::WorkClass::Data))
    }
}

impl<E> From<Fault> for Error<E> {
    fn from(fault: Fault) -> Self {
        Self::Fault(fault)
    }
}
