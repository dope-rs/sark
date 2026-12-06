use crate::field::metadata::map::record::Span;
use o3::depot::map::compact;

use crate::payload::compress::dynamic::{
    Field,
    index::{Key, Search},
    mode,
    table::{
        slot::Slot,
        state::{self, Size},
    },
};

mod ring;
mod storage;

pub(in crate::payload::compress::dynamic) use ring::{Buf, Cursor, Ring};
pub(in crate::payload::compress::dynamic) use storage::{Memory, PartsMut, Storage};

pub(in crate::payload::compress::dynamic::table) struct Entry<'a, M: mode::Kind> {
    pub(in crate::payload::compress::dynamic::table) slot: Slot,
    memory: Memory<'a, M>,
    relative: u32,
    physical: u32,
}

impl<'a, M: mode::Kind> Entry<'a, M> {
    /// # Safety
    /// Both indices must denote the same live record in this memory.
    pub(in crate::payload::compress::dynamic::table) unsafe fn read(
        memory: Memory<'a, M>,
        relative: u32,
        physical: u32,
    ) -> Self {
        // SAFETY: the live physical record remains immutable throughout this borrow.
        let slot = M::slot(unsafe { memory.parts().ledger.get_unchecked(physical as usize) });
        Self {
            memory,
            slot,
            relative,
            physical,
        }
    }

    pub(in crate::payload::compress::dynamic::table) fn size(&self) -> Size {
        let state = self.memory.state();
        let entries = &state.entries;
        let end = if self.relative == 0 {
            entries.tail()
        } else {
            let count = state.layout.period;
            let newer = state::position(count, self.physical, count.get() - 1);
            // SAFETY: the admitted nonzero relative index has a newer live neighbor.
            M::slot(unsafe { self.memory.parts().ledger.get_unchecked(newer as usize) }).start()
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
        let ring = Ring::new(self.memory.parts().arena);
        let len = self.slot.name_len();
        let start = self.slot.start();
        let mut spans = [ring.stored(start, len); N];
        if let Some(value) = spans.get_mut(1) {
            *value = ring.stored(start.advance(len, ring.len()), self.size().data_len() - len);
        }
        spans
    }
}

// SAFETY: this memory retains both the admitted directory layout and its bytes.
unsafe impl<const N: usize> compact::raw::Read for Search<'_, Memory<'_, mode::Direct>, N> {
    fn layout(&self) -> compact::Layout {
        self.source.state().layout.index.layout(Key::fields::<N>())
    }

    fn bytes(&self) -> &[u8] {
        self.source.parts().index
    }
}

// SAFETY: a directory member retains the digest of its immutable live record.
unsafe impl<const N: usize> compact::raw::Source for Search<'_, Memory<'_, mode::Direct>, N> {
    fn hash(value: compact::Value<'_, Self>) -> u64 {
        let owner = value.owner();
        let parts = owner.source.parts();
        let record = unsafe { parts.ledger.get_unchecked(value.index()) };
        Key::fields::<N>().of(record.digest())
    }
}

// SAFETY: the lookup only compares borrowed bytes while the live directory retains the row.
unsafe impl<const N: usize> compact::raw::Query for Search<'_, Memory<'_, mode::Direct>, N> {
    type Item = Option<usize>;

    fn get(value: compact::Value<'_, Self>) -> Self::Item {
        let owner = value.owner();
        let memory = owner.source;
        let physical = value.index() as u32;
        let count = value.capacity();
        let front = memory.state().entries.front();
        let relative = state::position(count, physical, count.get() - front);
        if relative as usize >= owner.retained {
            return None;
        }
        // SAFETY: directory admission retains this physical row; front gives its relative index.
        let entry = unsafe { Entry::read(memory, relative, physical) };
        owner.compare(relative as usize, entry.spans())
    }
}
