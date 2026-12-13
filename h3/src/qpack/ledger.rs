use core::num::NonZero;
use o3::depot::{heap::packed, map::keyed};

use crate::{qpack, stream};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct Id(pub(super) u64);

impl keyed::Cell for Id {
    fn home(&self) -> u64 {
        stream::home(self.0)
    }
}

impl From<Id> for u64 {
    fn from(id: Id) -> Self {
        id.0
    }
}

pub(crate) struct Deferred {
    pub(super) section: u32,
    pub(crate) required: Option<NonZero<u64>>,
}

/// Unacknowledged insertions and outstanding references both protect this
/// absolute index and every newer entry from eviction.
pub(super) fn floor(store: &packed::Store<Id>, received: u64) -> u64 {
    match store.minimum() {
        Some(floor) => floor.min(received),
        None => received,
    }
}

/// Move-only proof that one section and its stream queue can be committed to
/// this ledger generation without another capacity check or index lookup.
pub(super) struct Ledger<'a> {
    vacant: packed::Vacant<'a, Id>,
    received: u64,
    can_block: bool,
    range: Option<Range>,
}

pub(super) struct Search<'a> {
    limit: NonZero<u64>,
    range: &'a mut Option<Range>,
}

pub(super) struct Tracked<'a> {
    vacant: packed::Vacant<'a, Id>,
    range: Range,
    pivot: Option<u64>,
}

#[derive(Clone, Copy)]
struct Range {
    required: qpack::Reference,
    minimum: qpack::Reference,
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

impl<'a> Ledger<'a> {
    pub(super) fn new(
        store: &'a mut packed::Store<Id>,
        id: u64,
        limit: u64,
        received: u64,
    ) -> Option<Self> {
        let vacant = store.vacant(Id(id))?;
        let allowed = match vacant.counts() {
            packed::Counts::Linked(_) => true,
            packed::Counts::Idle(total) => u64::from(total) < limit,
        };
        Some(Self {
            vacant,
            received,
            can_block: allowed,
            range: None,
        })
    }

    pub(super) fn search(&mut self, next: u64) -> Option<Search<'_>> {
        let limit = if self.can_block { next } else { self.received };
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
        Some(Tracked {
            vacant: self.vacant,
            range: self.range?,
            pivot: self.can_block.then_some(self.received),
        })
    }
}

impl Tracked<'_> {
    /// `false` is reserved for the native response's sole initial section.
    pub(super) fn apply<const VISIBLE: bool>(self) -> Deferred {
        let required = self.range.required.required();
        let section =
            self.vacant
                .insert::<VISIBLE>(self.range.minimum.absolute(), required, self.pivot);
        Deferred {
            section,
            required: Some(required),
        }
    }
}

const _: () = {
    assert!(size_of::<packed::Vacant<'static, Id>>() == 40);
    assert!(size_of::<Ledger<'static>>() == 72);
    assert!(size_of::<Tracked<'static>>() == 72);
    assert!(size_of::<Option<Tracked<'static>>>() == 72);
    assert!(size_of::<Option<Ledger<'static>>>() == 72);
    assert!(size_of::<packed::Store<Id>>() == size_of::<usize>());
    assert!(size_of::<Option<packed::Store<Id>>>() == size_of::<usize>());
};
