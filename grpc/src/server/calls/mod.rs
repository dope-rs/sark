use o3::{
    alloc, mem,
    buffer::segments::source,
    depot::{capacity::Count, queue::pool, raw::Project as _},
};
use sark_core::manifold::{self, stream::Boundary};
use sark_h2::{conn::event, stream::Key};

use crate::{
    Reason, details, message,
    server::{call::{self, chunks, input, messages}},
};

pub(crate) mod capacity;

#[derive(Debug)]
pub(crate) enum Reserve {
    Capacity(capacity::Error),
    Occupied,
}

pub(super) enum Error {
    Credit(details::Credit),
    Chunks(details::Chunks),
    State,
}

impl Error {
    pub(super) fn status(self) -> crate::Status {
        match self {
            Self::Credit(error) => crate::Status::credit(Reason::IngressAccounting, error),
            Self::Chunks(error) => error.into(),
            Self::State => crate::Status::new(crate::Code::Internal, Reason::RequestUnknown),
        }
    }
}

pub(super) struct Input<'d> {
    pub(super) data: chunks::Pool<'d, event::Permit>,
    pub(super) messages: pool::Lanes<message::Frame<'d>>,
}

impl<'d> Input<'d> {
    pub(super) fn try_new(
        cap: Count,
        data: Count,
        messages: pool::Plan,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            data: chunks::Pool::try_new(data, cap)?,
            messages: pool::Lanes::try_new(messages)?,
        })
    }

    /// # Safety
    /// The input belongs to this store's admitted key and unchanged row extent.
    pub(super) unsafe fn stage(
        &mut self,
        key: Key,
        input: &mut input::Input<'d>,
        chunk: message::DataChunk<'d, event::Permit>,
        boundary: Boundary,
        local: usize,
        total: usize,
    ) -> Result<bool, crate::Status> {
        // SAFETY: the caller retains this store's admitted input row.
        let mut data = unsafe { self.data.bind(manifold::raw::Key::slot(key)) };
        data.try_stage(input, chunk, boundary, local, total)?;
        Ok(data.is_pending(&input.data))
    }

    /// # Safety
    /// The input belongs to these pools at the admitted key.
    pub(super) unsafe fn has_input(&mut self, key: Key, input: &input::Input<'d>) -> bool {
        // SAFETY: the caller retains the same input row.
        unsafe { self.data.bind(manifold::raw::Key::slot(key)) }.is_pending(&input.data)
    }

    /// # Safety
    /// The input belongs to these pools at the admitted key.
    pub(super) unsafe fn deframe(
        &mut self,
        key: Key,
        input: &mut input::Input<'d>,
        source: &source::Pool<'d>,
        limit: usize,
    ) -> Result<input::Turn<'d>, crate::Status> {
        // SAFETY: the caller retains the same input row.
        let mut data = unsafe { self.data.bind(manifold::raw::Key::slot(key)) };
        let turn = data.try_deframe(input, source)?;
        let input::Turn::Frame(frame) = turn else {
            return Ok(turn);
        };
        if input.head.is_some() {
            // SAFETY: a retained head admits this buffered row in the same input pools.
            let lane = unsafe { (&mut self.messages).project(manifold::raw::Key::slot(key)) };
            messages::try_push(lane, frame, limit)?;
            return Ok(if data.is_pending(&input.data) {
                input::Turn::Pending
            } else {
                input::Turn::Idle
            });
        }
        Ok(input::Turn::Frame(frame))
    }

    pub(super) fn release_live(
        &mut self,
        input: &mut input::Input<'d>,
        bytes: usize,
    ) -> Result<(), Error> {
        self.data.release_live(input, bytes).map_err(Error::Credit)
    }

    /// # Safety
    /// The active call belongs to both input pools at this admitted key.
    pub(super) unsafe fn release<T>(
        &mut self,
        key: Key,
        call: &mut call::Active<'d, T>,
    ) -> Result<(), Error> {
        let index = manifold::raw::Key::slot(key);
        if let Some(input) = call.input.as_mut() {
            // SAFETY: the caller retains this input row and its credit.
            unsafe { self.data.bind(index) }
                .try_release(input)
                .map_err(Error::Chunks)?;
            if input.head.is_some() {
                // SAFETY: the retained head admits this buffered row.
                unsafe { (&mut self.messages).project(index) }.clear();
            }
        }
        Ok(())
    }

    /// # Safety
    /// The occupied call belongs to these input pools at the admitted key.
    pub(super) unsafe fn finish<T>(
        &mut self,
        key: Key,
        mut call: mem::raw::Occupied<'_, call::Active<'d, T>>,
    ) -> Result<(), Error> {
        // SAFETY: the consumed loan retains this active value and row identity.
        unsafe { self.release(key, call.get_mut()) }?;
        call.clear();
        Ok(())
    }

    /// # Safety
    /// The record belongs to these input pools at its admitted key.
    pub(super) unsafe fn release_record<'r, T>(
        &mut self,
        record: &mut call::State<'r, 'd, T>,
    ) -> Result<(), Error> {
        let key = record.entry.key();
        if let Some(call) = record.active() {
            // SAFETY: this is the active value of the same admitted record.
            unsafe { self.release(key, call) }?;
        }
        Ok(())
    }

    pub(super) fn is_empty(&self) -> bool {
        self.data.is_empty() && self.messages.available() == self.messages.capacity()
    }
}
