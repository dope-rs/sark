use crate::field::metadata::map::record::Span;

use crate::payload::compress::dynamic::{
    Field, mode,
    table::{
        slot::Slot,
        state::{Place, Size},
    },
};

mod ring;
mod storage;
mod tip;

pub(in crate::payload::compress::dynamic) use ring::{Buf, Cursor, Ring};
pub(in crate::payload::compress::dynamic) use storage::{Memory, Parts, PartsMut, Storage};
pub(in crate::payload::compress::dynamic) use tip::{Find, Source, Tip};

pub(in crate::payload::compress::dynamic::table) struct Entry<'a, M: mode::Kind> {
    pub(in crate::payload::compress::dynamic::table) slot: Slot,
    parts: Parts<'a, M>,
    place: Place,
}

impl<'a, M: mode::Kind> Entry<'a, M> {
    /// # Safety
    /// The place must denote a live record in this memory.
    pub(in crate::payload::compress::dynamic::table) unsafe fn read(
        parts: Parts<'a, M>,
        place: Place,
    ) -> Self {
        // SAFETY: the live physical record remains immutable throughout this borrow.
        let slot = M::slot(unsafe { parts.ledger.get_unchecked(place.index()) });
        Self { parts, slot, place }
    }

    pub(in crate::payload::compress::dynamic::table) fn size(&self) -> Size {
        let state = self.parts.state;
        let entries = &state.entries;
        let end = if self.place.is_row(entries.front()) {
            entries.tail()
        } else {
            let newer = self.place.newer(state.layout.period).place();
            // SAFETY: a live record behind the front has a newer live neighbor.
            M::slot(unsafe { self.parts.ledger.get_unchecked(newer.index()) }).start()
        };
        let distance = self.slot.start().distance(end, state.layout.arena_len);
        if distance == 0 && entries.is_single() {
            Size::from_total(entries.size())
        } else {
            Size::from_data(distance)
        }
    }

    pub(in crate::payload::compress::dynamic::table) fn field(self) -> Field<'a> {
        let check = self.slot.validation();
        let [name, value] = self.spans();
        Field {
            name,
            value,
            proof: check.name(),
            validation: check,
        }
    }

    fn spans<const N: usize>(self) -> [Span<'a>; N] {
        let ring = Ring::new(self.parts.arena);
        let len = self.slot.name_len();
        let start = self.slot.start();
        let mut spans = [ring.stored(start, len); N];
        if let Some(value) = spans.get_mut(1) {
            *value = ring.stored(start.advance(len, ring.len()), self.size().data_len() - len);
        }
        spans
    }
}

