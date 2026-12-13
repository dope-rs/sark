use core::num::NonZero;
use o3::{alloc, depot::heap::packed};
use sark_core::http::{
    field::metadata::strings,
    payload::compress::dynamic::{hash, mode, plan, table::delta::buffer::Storage},
};

use crate::qpack::{
    dynamics,
    encoder::{Capacity, Error},
    ledger, stream,
};

pub(in crate::qpack) enum Tracking {
    Disabled,
    Active {
        table: dynamics::Table<mode::Direct>,
        ledger: packed::Store<ledger::Id>,
    },
}

const _: () = assert!(
    size_of::<Tracking>()
        == size_of::<(dynamics::Table<mode::Direct>, packed::Store<ledger::Id>)>()
);

pub(crate) struct State {
    pub(super) known_received_count: u64,
    pub(super) max_blocked_streams: u64,
    pub(super) outstanding: Tracking,
    pub(super) encoding: strings::Encoding,
    pub(super) section: Vec<u8>,
    pub(super) staged: Option<Storage>,
}

impl State {
    pub(super) fn new(tracking: Tracking) -> Self {
        Self {
            known_received_count: 0,
            max_blocked_streams: 0,
            outstanding: tracking,
            encoding: strings::Encoding::Plain,
            section: Vec::new(),
            staged: None,
        }
    }

    pub(crate) fn try_plan(
        table: plan::Plan<mode::Direct>,
        sections: packed::Plan<ledger::Id>,
        seed: hash::Seed,
    ) -> Result<Self, alloc::Error> {
        let table = dynamics::Table::try_new(table, 0, seed)?;
        Ok(Self::new(Tracking::Active {
            table,
            ledger: sections.allocate(())?,
        }))
    }

    pub(crate) fn allow(&mut self, maximum: u64) {
        if let Tracking::Active { table, .. } = &mut self.outstanding {
            table.allow(maximum);
        }
    }

    pub(crate) fn maximum(&self) -> usize {
        match &self.outstanding {
            Tracking::Active { table, .. } => table.maximum(),
            Tracking::Disabled => 0,
        }
    }

    pub(crate) fn insert_count(&self) -> u64 {
        match &self.outstanding {
            Tracking::Active { table, .. } => table.view().insert_count(),
            Tracking::Disabled => 0,
        }
    }

    pub(crate) fn deferred(
        &mut self,
        proof: &ledger::Deferred,
        stream: u64,
    ) -> Option<packed::Pending<'_>> {
        match &mut self.outstanding {
            Tracking::Active { ledger, .. } => ledger.deferred(proof.section, stream),
            Tracking::Disabled => None,
        }
    }

    pub(crate) fn cancel(&mut self, stream: u64) {
        if let Tracking::Active { ledger, .. } = &mut self.outstanding {
            ledger.cancel(ledger::Id(stream));
        }
    }

    pub(crate) fn plan_limit(&mut self, capacity: usize) -> Result<Capacity<&mut Self>, Error> {
        let limit = Capacity::new(capacity);
        match &self.outstanding {
            Tracking::Active { table, ledger } => {
                table.check_floor(capacity, ledger, self.known_received_count)?;
            }
            Tracking::Disabled if capacity != 0 => {
                return Err(dynamics::Capacity::Maximum {
                    requested: capacity,
                    maximum: 0,
                }
                .into());
            }
            Tracking::Disabled => {}
        }
        Ok(limit.bind(self))
    }

    pub(crate) fn set_blocked(&mut self, blocked: u64) {
        self.max_blocked_streams = blocked;
    }

    pub(crate) fn acknowledge(&mut self, id: u64) -> Result<(), stream::Error> {
        let head = match &mut self.outstanding {
            Tracking::Active { ledger, .. } => ledger.pop(ledger::Id(id)),
            Tracking::Disabled => None,
        };
        let (required, rows) = head.ok_or(stream::Error::UnknownSection { stream_id: id })?;
        if required > self.known_received_count {
            rows.advance(self.known_received_count, required);
            self.known_received_count = required;
        }
        Ok(())
    }

    pub(crate) fn increment(
        &mut self,
        delta: NonZero<u64>,
    ) -> Result<Increment<'_>, stream::Error> {
        let known = self.known_received_count;
        let received = known
            .checked_add(delta.get())
            .ok_or(stream::Error::IncrementOverflow {
                known,
                increment: delta.get(),
            })?;
        Ok(Increment {
            state: self,
            received,
        })
    }
}

pub(crate) struct Increment<'a> {
    state: &'a mut State,
    received: u64,
}

impl Increment<'_> {
    pub(crate) fn commit(self, pending: Option<u64>) -> Result<(), stream::Error> {
        let visible = pending.unwrap_or_else(|| self.state.insert_count());
        let received = self.received;
        let known = self.state.known_received_count;
        if received > visible {
            return Err(stream::Error::IncrementBeyondTable {
                known,
                increment: received - known,
                inserted: visible,
            });
        }
        if let Tracking::Active { ledger, .. } = &mut self.state.outstanding {
            ledger.rows().advance(known, received);
        }
        self.state.known_received_count = received;
        Ok(())
    }
}
