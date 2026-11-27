use std::num::NonZero;

use o3::{
    alloc,
    buffer::segments::source,
    depot::{capacity, queue::pool, raw::Project as _},
};
use sark_core::manifold::stream::Boundary;

use crate::{
    details, message,
    server::call::{credits, input},
};

#[derive(Default)]
pub(in crate::server) struct State {
    boundary: Boundary,
    charge: credits::Charge,
}

impl State {
    pub(in crate::server) fn end(&mut self) {
        self.boundary = Boundary::End;
    }
}

pub(in crate::server) struct Pool<'d, P> {
    lanes: pool::Lanes<message::DataChunk<'d, P>>,
    ledger: credits::Ledger,
}

/// One admitted ingress lane retaining its node pool and credit ledger.
pub(in crate::server) struct Queue<'a, 'd, P> {
    lane: pool::Lane<'a, message::DataChunk<'d, P>>,
    ledger: &'a mut credits::Ledger,
}

impl<'d, P> Pool<'d, P> {
    pub(in crate::server) fn try_new(
        cap: capacity::Count,
        calls: capacity::Count,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            lanes: pool::Lanes::try_new(pool::Plan::from_counts(cap, calls))?,
            ledger: credits::Ledger::default(),
        })
    }

    /// # Safety
    /// Index is a live or reserved call slot in this store's unchanged row extent.
    pub(in crate::server) unsafe fn bind(&mut self, index: usize) -> Queue<'_, 'd, P> {
        Queue {
            // SAFETY: the caller retains this store's admitted row index.
            lane: unsafe { (&mut self.lanes).project(index) },
            ledger: &mut self.ledger,
        }
    }

    pub(in crate::server) fn release_live(
        &mut self,
        stream: &mut input::Input<'d>,
        bytes: usize,
    ) -> Result<(), details::Credit> {
        self.ledger.shrink(&mut stream.data.charge, bytes)?.commit();
        Ok(())
    }

    pub(in crate::server) fn is_empty(&self) -> bool {
        self.lanes.available() == self.lanes.capacity() && self.ledger.used() == 0
    }
}

impl<'d, P> Queue<'_, 'd, P> {
    pub(in crate::server) fn is_pending(&self, state: &State) -> bool {
        !self.lane.is_empty() || matches!(state.boundary, Boundary::End)
    }

    pub(in crate::server) fn try_stage(
        &mut self,
        stream: &mut input::Input<'d>,
        chunk: message::DataChunk<'d, P>,
        boundary: Boundary,
        local: usize,
        total: usize,
    ) -> Result<(), details::Chunks> {
        if matches!(stream.data.boundary, Boundary::End) {
            return Err(details::Chunks::Closed);
        }
        if chunk.is_empty() {
            stream.data.boundary = boundary;
            return Ok(());
        }
        let update = self
            .ledger
            .try_grow(&mut stream.data.charge, chunk.len(), local, total)
            .map_err(details::Chunks::Grow)?;
        let vacant = self
            .lane
            .vacant()
            .ok_or(details::Chunks::Full(capacity::Shortage {
                requested: NonZero::<usize>::MIN,
                available: 0,
            }))?;
        vacant.append(chunk);
        stream.data.boundary = boundary;
        update.commit();
        Ok(())
    }

    pub(in crate::server) fn try_deframe(
        &mut self,
        stream: &mut input::Input<'d>,
        segments: &source::Pool<'d>,
    ) -> Result<input::Turn<'d>, crate::Status> {
        let next = match self.lane.front_mut() {
            Some(mut front) => {
                let chunk = front.get_mut();
                let next = stream.deframer.next(chunk, segments);
                if chunk.is_empty() {
                    front.pop();
                }
                next
            }
            None => Ok(None),
        };
        Ok(match next? {
            Some(frame) => input::Turn::Frame(frame.into_plain()?),
            None => match (self.lane.is_empty(), stream.data.boundary) {
                (false, _) => input::Turn::Pending,
                (true, Boundary::More) => input::Turn::Idle,
                (true, Boundary::End) if stream.deframer.is_idle() => input::Turn::Complete,
                (true, Boundary::End) => input::Turn::Incomplete,
            },
        })
    }

    pub(in crate::server) fn try_release(
        mut self,
        stream: &mut input::Input<'d>,
    ) -> Result<(), details::Chunks> {
        let bytes = stream.data.charge.amount();
        let release = self
            .ledger
            .shrink(&mut stream.data.charge, bytes)
            .map_err(details::Chunks::Shrink)?;
        self.lane.clear();
        release.commit();
        Ok(())
    }
}
