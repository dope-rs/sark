use core::num::NonZero;

use o3::depot::map::{
    self,
    keyed::{self, inline},
};

use crate::{qpack::ledger::store::Stream, stream};

#[derive(Clone, Copy)]
pub(in crate::qpack::ledger) struct Seat {
    id: u64,
    row: NonZero<u32>,
}

#[derive(Clone, Copy)]
pub(in crate::qpack::ledger) struct Id(pub(in crate::qpack::ledger) u64);

pub(in crate::qpack::ledger) enum Slot<'a> {
    Held(Stream),
    Open(inline::Vacant<'a, Seat, Id, ()>),
}

impl Seat {
    pub(in crate::qpack::ledger) const fn stream(&self) -> Stream {
        Stream::from_index(self.row.get() - 1)
    }
}

impl<'a> Slot<'a> {
    pub(in crate::qpack::ledger) fn new(
        seats: keyed::Cells<&'a mut [Option<Seat>]>,
        id: u64,
    ) -> Self {
        match seats.into_entry(Id(id)) {
            map::Entry::Occupied(seat) => Self::Held(seat.get().stream()),
            map::Entry::Vacant(free) => Self::Open(free),
        }
    }
}

impl keyed::Cell for Seat {
    fn home(&self) -> u64 {
        stream::home(self.id)
    }
}

impl keyed::Probe<Seat> for Id {
    fn hash(self) -> u64 {
        stream::home(self.0)
    }

    fn same(self, item: &Seat) -> Option<&Seat> {
        (item.id == self.0).then_some(item)
    }
}

impl keyed::Key<Seat> for Id {
    type Rest = Stream;

    fn make(self, rest: Stream) -> Seat {
        Seat {
            id: self.0,
            row: NonZero::<u32>::MIN.saturating_add(rest.raw()),
        }
    }
}

const _: () = assert!(size_of::<Option<Seat>>() == 16);
