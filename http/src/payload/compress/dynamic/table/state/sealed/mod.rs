use crate::payload::compress::dynamic::{
    ENTRY_OVERHEAD, Field, hash,
    mode::{self, records},
    table::{
        Storage,
        ring::{Buf, Cursor},
        slot::Slot,
        state::{Admission, Size, position},
    },
};

mod raw;

struct Change<'a, M: mode::Kind> {
    storage: &'a mut Storage<M>,
    physical: u32,
    len: u32,
    size: u32,
}

pub(in crate::payload::compress::dynamic::table) struct Ready<'a, M: mode::Kind>(Change<'a, M>);

pub(in crate::payload::compress::dynamic::table) struct Pop<'a, M: mode::Kind>(&'a mut Storage<M>);

impl<'a, M: mode::Kind> Ready<'a, M> {
    pub(in crate::payload::compress::dynamic::table) fn admit(
        storage: &'a mut Storage<M>,
        add: Size,
    ) -> Admission<'a, M> {
        let state = storage.state();
        let entries = &state.entries;
        let count = state.layout.period.get();
        if entries.len != 0
            && (entries.size as u64 + add.get() as u64 > u64::from(entries.limit)
                || entries.len >= count)
        {
            return Admission::Evict(Pop(storage));
        }
        let physical = if entries.len == 0 {
            0
        } else if entries.front == 0 {
            count - 1
        } else {
            entries.front - 1
        };
        let len = entries.len + 1;
        let size = entries.size + ENTRY_OVERHEAD as u32 + add.0;
        Admission::Ready(Self(Change {
            storage,
            physical,
            len,
            size,
        }))
    }

    fn write(&mut self, record: M::Record) {
        let parts = self.0.storage.parts_mut();
        // SAFETY: admission selected this exact bounded slot for the new record.
        unsafe { *parts.ledger.get_unchecked_mut(self.0.physical as usize) = record };
    }

    fn publish_row(self, tail: Cursor) {
        let change = self.0;
        let entries = &mut change.storage.state_mut().entries;
        entries.front = change.physical;
        entries.len = change.len;
        entries.tail = tail;
        entries.size = change.size;
    }
}

impl Ready<'_, mode::Direct> {
    pub(in crate::payload::compress::dynamic::table) fn insert(
        mut self,
        field: Field<'_>,
        digest: hash::Digest,
    ) {
        let parts = self.0.storage.parts_mut();
        let start = parts.state.entries.tail();
        let slot = Slot::pack(start, field.name.len(), field.validation);
        let mut ring = Buf::new(parts.arena);
        let (first, second) = field.name.parts();
        let cursor = ring.write(start, first);
        let cursor = ring.write(cursor, second);
        let (first, second) = field.value.parts();
        let cursor = ring.write(cursor, first);
        let tail = ring.write(cursor, second);
        self.write(records::Direct::new(slot, digest));
        // SAFETY: this initialized row belongs to neither directory before publication.
        unsafe { raw::insert(self.0.storage, self.0.physical) };
        self.publish_row(tail);
    }
}

impl Ready<'_, mode::Staged> {
    pub(in crate::payload::compress::dynamic::table) fn publish(
        mut self,
        record: records::Staged,
        tail: Cursor,
    ) {
        self.write(record);
        self.publish_row(tail);
    }
}

impl<'a, M: mode::Kind> Pop<'a, M> {
    pub(in crate::payload::compress::dynamic::table) fn oldest(
        storage: &'a mut Storage<M>,
    ) -> Option<Self> {
        let entries = &storage.state().entries;
        if entries.len == 0 || entries.size <= entries.limit {
            return None;
        }
        Some(Self(storage))
    }

    fn last(self) -> Change<'a, M> {
        let parts = self.0.memory().parts();
        let entries = &parts.state.entries;
        let count = parts.state.layout.period;
        let len = entries.len - 1;
        let physical = position(count, entries.front, len);
        let start = M::slot(unsafe { parts.ledger.get_unchecked(physical as usize) }).start();
        let end = if len == 0 {
            entries.tail
        } else {
            let newer = position(count, entries.front, len - 1) as usize;
            M::slot(unsafe { parts.ledger.get_unchecked(newer) }).start()
        };
        let distance = start.distance(end, parts.state.layout.arena_len);
        let size = if distance == 0 && len == 0 {
            0
        } else {
            entries.size - ENTRY_OVERHEAD as u32 - distance
        };
        Change {
            storage: self.0,
            physical,
            len,
            size,
        }
    }
}

impl<'a, M: mode::Kind> Change<'a, M> {
    fn retire(self) -> &'a mut Storage<M> {
        let entries = &mut self.storage.state_mut().entries;
        entries.size = self.size;
        entries.len = self.len;
        entries.reset();
        self.storage
    }
}

impl<'a> Pop<'a, mode::Direct> {
    pub(in crate::payload::compress::dynamic::table) fn remove(
        self,
    ) -> &'a mut Storage<mode::Direct> {
        let change = self.last();
        // SAFETY: the oldest live row is still a member of both directories.
        unsafe { raw::remove(change.storage, change.physical) };
        change.retire()
    }
}

impl<'a> Pop<'a, mode::Staged> {
    pub(in crate::payload::compress::dynamic::table) fn remove(
        self,
    ) -> &'a mut Storage<mode::Staged> {
        self.last().retire()
    }
}

const _: () = {
    assert!(size_of::<Pop<'_, mode::Direct>>() == size_of::<usize>());
    assert!(size_of::<Ready<'_, mode::Direct>>() == size_of::<(usize, [u32; 3])>());
};
