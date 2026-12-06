use o3::{
    alloc,
    depot::{capacity, map, map::compact},
};

mod raw;
mod store;

use core::num::NonZero;
use store::{Counts, Store};
pub(crate) use store::{Occupied, Plan};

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
    Index(compact::Error),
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
    slot: compact::Entry<store::raw::Table<'a, store::Free>>,
    received: u64,
    mode: Mode,
    range: Option<Range>,
}

pub(super) struct Tracked<'a> {
    slot: compact::Entry<store::raw::Table<'a, store::Free>>,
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

impl<'a> Admission<'a> {
    /// Publishes only the winner found while this admission stays unchanged.
    pub(super) fn select(
        &mut self,
        end: u64,
        entries: impl Iterator<Item = usize>,
    ) -> Option<qpack::Reference> {
        let mut best = None;
        for relative in entries {
            let Some(required) = end.checked_sub(relative as u64).and_then(NonZero::new) else {
                continue;
            };
            let index = qpack::Reference::from_count(required);
            if matches!(self.mode, Mode::Full) && !index.is_received(self.received) {
                continue;
            }
            best = Some(match best {
                Some(current) => index.max(current),
                None => index,
            });
        }
        let index = best?;
        self.range = Some(match self.range {
            None => Range::new(index),
            Some(range) => Range::extend(range, index),
        });
        Some(index)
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
            slot: self.slot,
            counts: Counts::new(range.required, range.minimum),
            mode: self.mode,
            received: self.received,
        })
    }
}

impl Tracked<'_> {
    /// `false` is reserved for the native response's sole initial section.
    pub(super) fn apply(self, visible: bool) {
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
        store::raw::Table::apply(self.slot, self.counts, blocking, bucket, active, visible);
    }
}

impl Ledger {
    pub(super) fn try_new(plan: Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            store: store::raw::allocate(plan)?,
        })
    }

    pub(super) fn admit(&mut self, id: u64, limit: u64, received: u64) -> Option<Admission<'_>> {
        let ledger = self;
        use compact::Access as _;

        let slot = store::raw::Table::vacant(ledger, id)?
            .entry(map::Hasher::hash(&qpack::StreamHash, &id), &id);
        let (prior, blocked) = store::raw::Table::state(&slot);
        let mode = if let Some(count) = NonZero::new(prior) {
            Mode::Existing(count)
        } else if u64::from(blocked) < limit {
            Mode::Available(blocked)
        } else {
            Mode::Full
        };
        Some(Admission {
            slot,
            received,
            mode,
            range: None,
        })
    }

    /// Unacknowledged insertions and outstanding references both protect this
    /// absolute index and every newer entry from eviction.
    pub(super) fn floor(&self, received: u64) -> u64 {
        store::raw::minimum(&self.store).map_or(received, |floor| floor.min(received))
    }

    pub(super) fn initial(&mut self, id: u64) -> Option<Occupied<'_>> {
        store::raw::Table::lookup(self, id).map(store::raw::Table::initial)
    }

    pub(super) fn acknowledge(&mut self, id: u64, received: u64) -> Result<u64, stream::Error> {
        let found = store::raw::Table::lookup(self, id)
            .ok_or(stream::Error::UnknownSection { stream_id: id })?;
        store::raw::Table::acknowledge(found, id, received)
    }

    pub(super) fn cancel(&mut self, id: u64) {
        if let Some(found) = store::raw::Table::lookup(self, id) {
            store::raw::Table::cancel(found);
        }
    }

    /// Advances the frontier by one step the decoder already proved monotone.
    pub(super) fn advance(&mut self, advance: Advance) {
        raw::Frontier::advance(&mut self.store, advance);
    }
}

const _: () = {
    assert!(core::mem::size_of::<Admission<'static>>() == 64);
    assert!(core::mem::size_of::<Tracked<'static>>() == 64);
    assert!(core::mem::size_of::<Option<Tracked<'static>>>() == 64);
    assert!(
        core::mem::size_of::<Option<Admission<'static>>>()
            == core::mem::size_of::<Admission<'static>>()
    );
    assert!(core::mem::size_of::<Ledger>() == core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Option<Ledger>>() == core::mem::size_of::<usize>());
};
