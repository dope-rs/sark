use dope_quic::wire::stream::Id;
use o3::{
    alloc,
    depot::map::{
        self, Entry,
        keyed::{Full, Hashed, Ranked, linked},
    },
};

use crate::{
    qpack::{self, decoder},
    stream,
};

type Waits = Ranked<Id, qpack::Reference, ()>;
type Cells = Box<[Option<linked::Link>]>;

/// Fixed receiver-side ownership for QPACK-blocked streams.
pub(super) struct Blocked {
    waits: linked::Table<Waits, Cells>,
}

#[must_use = "a blocked-stream removal must be committed after feedback is prepared"]
pub(super) struct Removal<'a> {
    entry: linked::Occupied<'a, Waits, Cells>,
}

fn hashed(id: Id) -> Hashed<Id> {
    Hashed {
        key: id,
        hash: stream::home(id.get()),
    }
}

impl Blocked {
    pub(super) fn try_new(plan: map::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            waits: linked::Table::try_new(plan)?,
        })
    }

    pub(super) fn contains(&self, id: Id) -> bool {
        self.waits.get(hashed(id)).is_some()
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

    pub(super) fn removal(&mut self, id: Id) -> Option<Removal<'_>> {
        self.waits
            .occupied(hashed(id))
            .map(|entry| Removal { entry })
    }
}

impl Removal<'_> {
    pub(super) fn commit(self) {
        self.entry.into_inner();
    }
}
