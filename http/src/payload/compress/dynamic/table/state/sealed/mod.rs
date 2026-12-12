use crate::{
    field::metadata::map::record::Entry,
    payload::compress::dynamic::{
        ENTRY_OVERHEAD, Whole,
        mode::{self, records},
        table::{
            self,
            slot::Slot,
            state::{Entries, Place, Row, Size, State},
        },
    },
};

mod raw;

pub(in crate::payload::compress::dynamic::table) struct Fresh<'a> {
    pub(in crate::payload::compress::dynamic::table) field: Entry<'a>,
    pub(in crate::payload::compress::dynamic::table) check: Whole,
    pub(in crate::payload::compress::dynamic::table) name: Option<u32>,
    pub(in crate::payload::compress::dynamic::table) exact: u32,
    pub(in crate::payload::compress::dynamic::table) size: Size,
}

pub(in crate::payload::compress::dynamic::table) trait Records:
    mode::Kind
{
    unsafe fn remove(
        parts: &mut table::raw::PartsMut<'_, Self>,
        place: Place,
        left: u32,
    ) -> (Option<Row>, table::raw::Cursor);
}

impl Records for mode::Direct {
    unsafe fn remove(
        parts: &mut table::raw::PartsMut<'_, Self>,
        place: Place,
        left: u32,
    ) -> (Option<Row>, table::raw::Cursor) {
        unsafe {
            raw::remove(parts, place);
            prior(parts, place, left)
        }
    }
}

impl Records for mode::Staged {
    unsafe fn remove(
        parts: &mut table::raw::PartsMut<'_, Self>,
        place: Place,
        left: u32,
    ) -> (Option<Row>, table::raw::Cursor) {
        unsafe { prior(parts, place, left) }
    }
}

unsafe fn write<M: mode::Kind>(
    parts: &mut table::raw::PartsMut<'_, M>,
    row: Row,
    record: M::Record,
) {
    // SAFETY: admission selected this exclusive slot outside the live range.
    unsafe { *parts.ledger.get_unchecked_mut(row.place().index()) = record };
}

unsafe fn prior<M: mode::Kind>(
    parts: &table::raw::PartsMut<'_, M>,
    place: Place,
    left: u32,
) -> (Option<Row>, table::raw::Cursor) {
    if left == 0 {
        return (None, table::raw::Cursor::ZERO);
    }
    let row = place.newer(parts.state.layout.period);
    // SAFETY: the live predecessor is in the ledger.
    let start = M::slot(unsafe { parts.ledger.get_unchecked(row.place().index()) }).start();
    (Some(row), start)
}

/// A retained prefix of a multi-row table occupies less than one arena turn.
fn evict<M: Records>(parts: &mut table::raw::PartsMut<'_, M>, limit: u32) {
    let state = &*parts.state;
    if state.entries.size <= limit {
        return;
    }
    let capacity = state.layout.arena_len;
    let tail = state.entries.tail;
    let mut len = state.entries.len;
    let mut place = state.entries.front.older(len - 1, state.layout.period);
    loop {
        len -= 1;
        // SAFETY: the row is still live and len denotes its remaining predecessors.
        let (next, start) = unsafe { M::remove(parts, place, len) };
        let Some(next) = next else {
            parts.state.entries.clear();
            return;
        };
        let size = len * ENTRY_OVERHEAD as u32 + start.distance(tail, capacity);
        if size <= limit {
            parts.state.entries.len = len;
            parts.state.entries.size = size;
            return;
        }
        place = next.place();
    }
}

pub(in crate::payload::compress::dynamic::table) fn trim<M: Records>(
    storage: &mut table::raw::Storage<M>,
    limit: usize,
) {
    let mut parts = storage.parts_mut();
    parts
        .state
        .entries
        .set_limit(limit, parts.state.layout.capacity());
    let keep = parts.state.entries.limit;
    evict(&mut parts, keep);
}

/// The admitted bytes include each row's overhead and therefore bound the ledger count.
fn vacancy<M: mode::Kind>(state: &State<M>) -> Row {
    state.entries.front.place().newer(state.layout.period)
}

fn commit(entries: &mut Entries, row: Row, tail: table::raw::Cursor, size: Size) {
    entries.front = row;
    entries.tail = tail;
    entries.len += 1;
    entries.size += size.get() as u32;
}

unsafe fn append(parts: &mut table::raw::PartsMut<'_, mode::Direct>, fresh: Fresh<'_>) {
    let row = vacancy(parts.state);
    let start = parts.state.entries.tail;
    let slot = Slot::pack(start, fresh.field.name.len(), fresh.check);
    let mut ring = table::raw::Buf::new(parts.arena);
    let cursor = ring.write(start, fresh.field.name);
    let tail = ring.write(cursor, fresh.field.value);
    // SAFETY: admission selected this unindexed slot for the newly written field.
    unsafe { raw::insert(parts, &fresh, slot, row) };
    commit(&mut parts.state.entries, row, tail, fresh.size);
}

/// # Safety
/// The journal was finished against this unchanged table, with the stated eviction count.
pub(in crate::payload::compress::dynamic::table) unsafe fn apply<'a>(
    storage: &mut table::raw::Storage<mode::Direct>,
    removed: u32,
    fields: impl Iterator<Item = Fresh<'a>>,
) {
    let mut parts = storage.parts_mut();
    let entries = &parts.state.entries;
    if removed != 0 {
        let left = entries.len - removed;
        let period = parts.state.layout.period;
        let mut place = entries.front.older(entries.len - 1, period);
        for _ in 0..removed {
            // SAFETY: this exact suffix was excluded by the finished journal.
            unsafe { raw::remove(&mut parts, place) };
            place = place.newer(period).place();
        }
        if left == 0 {
            parts.state.entries.clear();
        } else {
            let state = &mut *parts.state;
            let oldest = unsafe { parts.ledger.get_unchecked(place.index()) };
            let start = <mode::Direct as mode::Private>::slot(oldest).start();
            state.entries.len = left;
            state.entries.size = left * ENTRY_OVERHEAD as u32
                + start.distance(state.entries.tail, state.layout.arena_len);
        }
    }
    for fresh in fields {
        // SAFETY: all remaining fields fit together with the retained base.
        unsafe { append(&mut parts, fresh) };
    }
}

pub(in crate::payload::compress::dynamic::table) fn publish(
    storage: &mut table::raw::Storage<mode::Staged>,
    slot: Slot,
    tail: table::raw::Cursor,
    size: Size,
) {
    let mut parts = storage.parts_mut();
    let keep = parts.state.entries.limit - size.get() as u32;
    evict(&mut parts, keep);
    let row = vacancy(parts.state);
    // SAFETY: admission selected this slot outside the live range.
    unsafe { write(&mut parts, row, records::Staged::new(slot)) };
    commit(&mut parts.state.entries, row, tail, size);
}
