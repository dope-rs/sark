use core::num::NonZero;
use dope_quic::wire::stream::Kind;
use o3::depot::{heap::packed, map::keyed};
use sark_core::manifold::stream::Home;

use crate::qpack;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct Id(pub(super) u64);

impl keyed::Cell for Id {
    fn home(&self) -> u64 {
        self.0.home::<{ Kind::BITS }>()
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
    base: u64,
    next: u64,
    floor: &'a mut u64,
    range: &'a mut Option<Range>,
}

pub(super) struct Relative<const POST: bool>(u64);

impl<const POST: bool> Relative<POST> {
    pub(super) const fn get(self) -> u64 {
        self.0
    }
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
    pub(super) fn has_staged(&self) -> bool {
        self.limit.get() > self.base
    }

    pub(super) fn first(&self) -> Option<usize> {
        usize::try_from(self.base.saturating_sub(self.limit.get())).ok()
    }

    pub(super) fn publish<const POST: bool>(&mut self, relative: usize) -> Option<Relative<POST>> {
        let end = if POST { self.next } else { self.base };
        let index = qpack::Reference::from_count(NonZero::new(end - relative as u64)?);
        *self.range = Some(match *self.range {
            None => Range::new(index),
            Some(range) => Range::extend(range, index),
        });
        Some(Relative(if POST {
            index.absolute() - self.base
        } else {
            *self.floor = (*self.floor).min(index.absolute());
            relative as u64
        }))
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

    pub(super) fn search<'s>(
        &'s mut self,
        base: u64,
        next: u64,
        floor: &'s mut u64,
    ) -> Option<Search<'s>> {
        let limit = if self.can_block { next } else { self.received };
        Some(Search {
            limit: NonZero::new(limit)?,
            base,
            next,
            floor,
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
