use o3::{alloc, depot::capacity};

mod raw;
mod store;

use core::num::NonZero;
use store::{Counts, Section, Store, seat::Slot};
pub(crate) use store::{Occupied, Plan};

pub(crate) struct Deferred {
    section: Section,
    pub(crate) required: Option<NonZero<u64>>,
}

use crate::qpack::{self, stream};

/// One received-count advance, monotone because it is built only from its own
/// exact increment step.
#[derive(Clone, Copy)]
pub(in crate::qpack) struct Advance {
    previous: u64,
    received: u64,
}

impl Advance {
    /// Builds the advance one exact increment step proves. The single
    /// `checked_add` bounds the step and establishes that the new count follows
    /// the previous one, so no later stage re-checks that order.
    pub(in crate::qpack) const fn from_step(previous: u64, step: u64) -> Option<Self> {
        match previous.checked_add(step) {
            Some(received) => Some(Self { previous, received }),
            None => None,
        }
    }

    /// The exact received count this advance establishes.
    pub(in crate::qpack) const fn received(self) -> u64 {
        self.received
    }

    /// Advances to at least `floor`, keeping the frontier when it already
    /// reached it. The result is bounded by the larger of the two counts, so no
    /// step here can overflow or fall below the frontier.
    pub(in crate::qpack) const fn at_least(previous: u64, floor: u64) -> Self {
        Self {
            previous,
            received: if floor > previous { floor } else { previous },
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Error {
    Capacity(capacity::Error),
    Plane {
        offset: usize,
        capacity: usize,
        width: usize,
    },
    Length {
        len: usize,
    },
    Overflow(alloc::Overflow),
}

impl From<capacity::Error> for Error {
    fn from(error: capacity::Error) -> Self {
        Self::Capacity(error)
    }
}

impl From<alloc::Overflow> for Error {
    fn from(error: alloc::Overflow) -> Self {
        Self::Overflow(error)
    }
}

/// Move-only proof that one section and its stream queue can be committed to
/// this ledger generation without another capacity check or index lookup.
pub(super) struct Admission<'a> {
    table: store::raw::Table<'a, store::Free>,
    slot: Slot<'a>,
    received: u64,
    mode: Mode,
    range: Option<Range>,
}

pub(super) struct Search<'a> {
    limit: NonZero<u64>,
    range: &'a mut Option<Range>,
}

pub(super) struct Tracked<'a> {
    table: store::raw::Table<'a, store::Free>,
    slot: Slot<'a>,
    counts: Counts,
    mode: Mode,
    received: u64,
}

/// Fixed-capacity ownership ledger for committed dynamic field references.
/// Every slab, index, link, and ordering plane occupies one exact allocation.
pub(super) struct Ledger {
    store: Store,
}

#[derive(Clone, Copy)]
struct Range {
    required: qpack::Reference,
    minimum: qpack::Reference,
}

#[derive(Clone, Copy)]
enum Mode {
    Full,
    Existing(NonZero<u32>),
    Available(u32),
}

impl Range {
    const fn new(index: qpack::Reference) -> Self {
        Self {
            required: index,
            minimum: index,
        }
    }

    fn extend(range: Self, index: qpack::Reference) -> Self {
        Self {
            required: range.required.max(index),
            minimum: range.minimum.min(index),
        }
    }
}

impl Search<'_> {
    pub(super) fn allows_after(&self, base: u64) -> bool {
        self.limit.get() > base
    }

    pub(super) fn first(&self, end: u64) -> u64 {
        end.saturating_sub(self.limit.get())
    }

    pub(super) fn publish(&mut self, end: u64, relative: u64) -> Option<qpack::Reference> {
        let index = qpack::Reference::from_count(NonZero::new(end - relative)?);
        *self.range = Some(match *self.range {
            None => Range::new(index),
            Some(range) => Range::extend(range, index),
        });
        Some(index)
    }
}

impl<'a> Admission<'a> {
    pub(super) fn search(&mut self, next: u64) -> Option<Search<'_>> {
        let limit = match self.mode {
            Mode::Full => self.received,
            Mode::Existing(_) | Mode::Available(_) => next,
        };
        Some(Search {
            limit: NonZero::new(limit)?,
            range: &mut self.range,
        })
    }

    pub(super) fn required(&self) -> u64 {
        match self.range {
            Some(range) => range.required.required().get(),
            None => 0,
        }
    }

    pub(super) fn track(self) -> Option<Tracked<'a>> {
        let range = self.range?;
        Some(Tracked {
            table: self.table,
            slot: self.slot,
            counts: Counts::new(range.required, range.minimum),
            mode: self.mode,
            received: self.received,
        })
    }
}

impl Tracked<'_> {
    /// `false` is reserved for the native response's sole initial section.
    pub(super) fn apply<const VISIBLE: bool>(self) -> Deferred {
        let bucket = match self.mode {
            Mode::Full => None,
            _ => raw::Bucket::after(self.received, self.counts.required()),
        };
        let step = u32::from(bucket.is_some());
        let (blocking, active) = match self.mode {
            Mode::Existing(prior) => (prior.get() + step, None),
            Mode::Available(total) if step != 0 => (1, Some(total + 1)),
            Mode::Available(_) | Mode::Full => (0, None),
        };
        let section = self
            .table
            .apply(self.slot, self.counts, blocking, bucket, active, VISIBLE);
        Deferred {
            section,
            required: NonZero::new(self.counts.required()),
        }
    }
}

impl Ledger {
    pub(super) fn try_new(plan: Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            store: store::raw::allocate(plan)?,
        })
    }

    pub(super) fn admit(&mut self, id: u64, limit: u64, received: u64) -> Option<Admission<'_>> {
        let (rows, seats) = store::raw::split(&mut self.store);
        let table = store::raw::Table::vacant(rows)?;
        let slot = Slot::new(seats, id);
        let (prior, blocked) = table.state(&slot);
        let mode = if let Some(count) = NonZero::new(prior) {
            Mode::Existing(count)
        } else if u64::from(blocked) < limit {
            Mode::Available(blocked)
        } else {
            Mode::Full
        };
        Some(Admission {
            table,
            slot,
            received,
            mode,
            range: None,
        })
    }

    /// Unacknowledged insertions and outstanding references both protect this
    /// absolute index and every newer entry from eviction.
    pub(super) fn floor(&self, received: u64) -> u64 {
        store::raw::minimum(store::raw::look(&self.store)).map_or(received, |floor| floor.min(received))
    }

    pub(super) fn deferred(&mut self, proof: &Deferred, id: u64) -> Option<Occupied<'_>> {
        store::raw::deferred(&mut self.store, proof.section, id)
    }

    pub(super) fn acknowledge(&mut self, id: u64, received: u64) -> Result<u64, stream::Error> {
        store::raw::Table::lookup(&mut self.store, id)
            .ok_or(stream::Error::UnknownSection { stream_id: id })?
            .acknowledge(id, received)
    }

    pub(super) fn cancel(&mut self, id: u64) {
        if let Some(found) = store::raw::Table::lookup(&mut self.store, id) {
            found.cancel();
        }
    }

    /// Advances the frontier by one step the decoder already proved monotone.
    pub(super) fn advance(&mut self, advance: Advance) {
        raw::Frontier::advance(&mut store::raw::split(&mut self.store).0, advance);
    }
}

const _: () = {
    assert!(core::mem::size_of::<Admission<'static>>() == 96);
    assert!(core::mem::size_of::<Tracked<'static>>() == 96);
    assert!(core::mem::size_of::<Option<Tracked<'static>>>() == 96);
    assert!(
        core::mem::size_of::<Option<Admission<'static>>>()
            == core::mem::size_of::<Admission<'static>>()
    );
    assert!(core::mem::size_of::<Ledger>() == core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Option<Ledger>>() == core::mem::size_of::<usize>());
};
