use dope_quic::wire::stream::{Id, Kind};
use o3::{
    alloc,
    depot::capacity::Full,
    depot::map::{
        self, Entry,
        keyed::{Hashed, Ranked, linked, pool::Owner as _},
    },
};
use sark_core::manifold::stream::Home;

use crate::qpack::{self, decoder};

type Waits = Ranked<Id, qpack::Reference, ()>;
type Cells = Box<[Option<linked::Link>]>;

/// Fixed receiver-side ownership for QPACK-blocked streams.
pub(super) struct Blocked {
    waits: linked::Table<Waits, Cells>,
}

fn hashed(id: Id) -> Hashed<Id> {
    Hashed {
        key: id,
        hash: id.get().home::<{ Kind::BITS }>(),
    }
}

impl Blocked {
    pub(super) fn try_new(plan: map::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            waits: linked::Table::try_new(plan)?,
        })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.waits.pool().is_empty()
    }

    pub(super) fn contains(&self, id: Id) -> bool {
        !self.is_empty() && self.waits.get(hashed(id)).is_some()
    }

    pub(super) fn block(&mut self, id: Id, needed: qpack::Reference) -> Result<(), decoder::Error> {
        match self.waits.entry(hashed(id)) {
            Ok(Entry::Occupied(entry)) if *entry.get().rank() == needed => Ok(()),
            Ok(Entry::Occupied(entry)) => Err(decoder::Error::BlockedConflict {
                stream_id: id.get(),
                current: *entry.get().rank(),
                required: needed,
            }),
            Ok(Entry::Vacant(entry)) => {
                entry.insert((needed, ()));
                Ok(())
            }
            Err(Full) => Err(decoder::Error::BlockedLimit {
                stream_id: id.get(),
                required: needed,
                limit: self.waits.pool().len(),
            }),
        }
    }

    pub(super) fn pop_ready(&mut self, count: u64) -> Option<Id> {
        let entry = self.waits.peek_mut()?;
        if !entry.get().rank().is_received(count) {
            return None;
        }
        Some(*entry.into_inner().key())
    }

    pub(super) fn has_ready(&self, count: u64) -> bool {
        self.waits
            .peek()
            .is_some_and(|entry| entry.rank().is_received(count))
    }

    pub(super) fn remove(&mut self, id: Id) {
        if !self.is_empty()
            && let Some(entry) = self.waits.occupied(hashed(id))
        {
            entry.into_inner();
        }
    }
}
