use core::cmp;

use o3::depot::{self, heap};

use crate::qpack::ledger::store::{Insert, Occupied, Resident, Retired, Section, Store};

pub(in crate::qpack::ledger) fn push(insert: Insert<'_>) -> Occupied<'_> {
    let Insert { owner, section, .. } = insert;
    // SAFETY: Insert retains this absent section and the same Store's admitted free slot.
    unsafe { heap::raw::Source::append(&mut *owner, section) };
    Occupied { owner, section }
}

pub(in crate::qpack::ledger) fn remove(resident: Resident<'_>) -> Retired<'_> {
    let Resident {
        owner,
        section,
        position,
        ..
    } = resident;
    // SAFETY: Resident retains this initialized position and its reciprocal reverse map.
    unsafe { heap::raw::Source::remove(&mut *owner, position.raw() as usize) };
    Retired { owner, section }
}

// SAFETY: the heap engine retains this exclusive Store and stable SoA layout.
// Every moved section remains live; heap_write restores its reverse position.
unsafe impl heap::raw::Source for Store {
    type Value = Section;

    fn len(&self) -> u32 {
        self.header().heap_len
    }

    unsafe fn len_mut(&mut self) -> &mut u32 {
        &mut self.header_mut().heap_len
    }

    unsafe fn compare(&self, position: usize, value: &Section) -> cmp::Ordering {
        // SAFETY: the engine retains this initialized position and live replacement.
        let other = unsafe { Store::heap_read(depot::raw::Proof::new((self, position))) };
        unsafe { compare(self, *value, other) }
    }

    unsafe fn compare_at(&self, left: usize, right: usize) -> cmp::Ordering {
        // SAFETY: both initialized positions belong to this unchanged ordering domain.
        let left = unsafe { Store::heap_read(depot::raw::Proof::new((self, left))) };
        let right = unsafe { Store::heap_read(depot::raw::Proof::new((self, right))) };
        unsafe { compare(self, left, right) }
    }

    unsafe fn read<const REMOVE: bool>(&mut self, position: usize) -> Section {
        // SAFETY: the engine consumes this exact initialized position once.
        unsafe { Store::heap_clear::<REMOVE>(depot::raw::Proof::new((self, position))) }
    }

    unsafe fn shift(&mut self, source: usize, target: usize) {
        // SAFETY: the source is initialized and target is the same Store's current hole.
        let section = unsafe { Store::heap_read(depot::raw::Proof::new((&*self, source))) };
        unsafe { Store::heap_write(depot::raw::Proof::new((self, target, section))) };
    }

    unsafe fn write<const PLACE: bool>(&mut self, position: usize, section: Section) {
        // SAFETY: the live held section fills this Store's final hole exactly once.
        unsafe { Store::heap_write(depot::raw::Proof::new((self, position, section))) };
    }
}

/// # Safety
/// Both sections remain live in this Store's retained ordering domain.
unsafe fn compare(owner: &Store, left: Section, right: Section) -> cmp::Ordering {
    let left = unsafe { Store::heap_counts(depot::raw::Proof::new((owner, left))) };
    let right = unsafe { Store::heap_counts(depot::raw::Proof::new((owner, right))) };
    (left.minimum(), left.required()).cmp(&(right.minimum(), right.required()))
}
