use core::{mem, ptr};

use o3::alloc::{self, tail};

use crate::payload::compress::dynamic::{
    ENTRY_OVERHEAD, hash, index, insert, mode, plan,
    plan::layout::Layout,
    table::{self, slot::Slot, state},
};

pub(in crate::payload::compress::dynamic) struct Storage<M: mode::Kind> {
    block: tail::raw::Block<state::State<M>, u8>,
}

#[derive(Clone, Copy)]
pub(in crate::payload::compress::dynamic) struct Memory<'a, M: mode::Kind> {
    block: tail::raw::View<'a, state::State<M>, u8>,
}

pub(in crate::payload::compress::dynamic) struct Parts<'a, M: mode::Kind> {
    pub(in crate::payload::compress::dynamic) state: &'a state::State<M>,
    pub(in crate::payload::compress::dynamic) ledger: &'a [M::Record],
    pub(in crate::payload::compress::dynamic) index: &'a [u8],
    pub(in crate::payload::compress::dynamic) arena: &'a [u8],
}

pub(in crate::payload::compress::dynamic) struct PartsMut<'a, M: mode::Kind> {
    pub(in crate::payload::compress::dynamic) state: &'a mut state::State<M>,
    pub(in crate::payload::compress::dynamic) ledger: &'a mut [M::Record],
    pub(in crate::payload::compress::dynamic) index: &'a mut [u8],
    pub(in crate::payload::compress::dynamic) arena: &'a mut [u8],
}

impl Storage<mode::Direct> {
    pub(in crate::payload::compress::dynamic) fn clear(&mut self) {
        let parts = self.parts_mut();
        // SAFETY: the same exclusive owner retires both directories and all live records.
        unsafe { index::raw::reset(&parts.state.layout.index, parts.index) };
        parts.state.clear();
    }

    pub(in crate::payload::compress::dynamic) fn try_new(
        plan: plan::Plan<mode::Direct>,
        limit: usize,
        seed: hash::Seed,
    ) -> Result<Self, alloc::Error> {
        let state = state::State::new(plan.layout, limit, seed, ());
        let memory = plan.allocation.try_allocate()?;
        let block = memory.fill(state, |state, offset| {
            let start = state.layout.ledger_len as usize;
            let end = state.layout.arena_start as usize;
            if offset >= start && offset < end {
                state.layout.index.byte(offset - start)
            } else {
                0
            }
        });
        Ok(Self { block })
    }
}

impl Storage<mode::Staged> {
    pub(in crate::payload::compress::dynamic) fn copy<const NAME: bool>(
        &mut self,
        index: usize,
    ) -> Result<(Slot, state::Size, table::raw::Cursor), insert::Error> {
        let entry = self
            .memory()
            .get(index)
            .ok_or_else(|| insert::Error::Index {
                index,
                len: self.state().entries.len(),
            })?;
        let slot = entry.slot;
        let size = if NAME {
            state::Size::from_data(slot.name_len() as u32)
        } else {
            entry.size()
        };
        let parts = self.parts_mut();
        let capacity = parts.arena.len();
        let base = parts.arena.as_mut_ptr();
        let start = parts.state.entries.tail();
        let mut source = slot.start();
        let mut target = start;
        let mut left = size.data_len();
        while left != 0 {
            let chunk = left
                .min(capacity - source.index())
                .min(capacity - target.index());
            // SAFETY: Staged reserves two data extents. Committed bytes end at
            // start and fit one extent; the copy starts there and fits the other.
            unsafe {
                ptr::copy_nonoverlapping(base.add(source.index()), base.add(target.index()), chunk)
            };
            source = source.advance(chunk, capacity);
            target = target.advance(chunk, capacity);
            left -= chunk;
        }
        Ok((slot.at(start), size, target))
    }

    pub(in crate::payload::compress::dynamic) fn try_new(
        plan: plan::Plan<mode::Staged>,
        limit: usize,
    ) -> Result<Self, alloc::Error> {
        let state = state::State::new(plan.layout, limit, (), insert::State::default());
        let memory = plan.allocation.try_allocate()?;
        let block = memory.repeat(state, 0);
        Ok(Self { block })
    }
}

impl<M: mode::Kind> Storage<M> {
    pub(in crate::payload::compress::dynamic) fn state(&self) -> &state::State<M> {
        tail::raw::View::new(&self.block).header()
    }

    pub(in crate::payload::compress::dynamic) fn state_mut(&mut self) -> &mut state::State<M> {
        self.block.header_mut()
    }

    pub(in crate::payload::compress::dynamic) fn memory(&self) -> Memory<'_, M> {
        Memory {
            block: tail::raw::View::new(&self.block),
        }
    }

    pub(in crate::payload::compress::dynamic) fn parts_mut(&mut self) -> PartsMut<'_, M> {
        let (state, bytes) = self.block.parts_mut();
        let (ledger, index, arena) = planes(&state.layout, bytes.as_mut_ptr());
        // SAFETY: the plan partitions this exclusive allocation into disjoint planes.
        unsafe {
            PartsMut {
                state,
                ledger: &mut *ledger,
                index: &mut *index,
                arena: &mut *arena,
            }
        }
    }
}

impl<'a, M: mode::Kind> Memory<'a, M> {
    pub(in crate::payload::compress::dynamic) fn state(self) -> &'a state::State<M> {
        self.block.header()
    }

    pub(in crate::payload::compress::dynamic) fn parts(self) -> Parts<'a, M> {
        let state = self.state();
        let (ledger, index, arena) =
            planes(&state.layout, self.block.as_slice().as_ptr().cast_mut());
        // SAFETY: the block retains initialized, aligned planes for this shared borrow.
        unsafe {
            Parts {
                state,
                ledger: &*ledger,
                index: &*index,
                arena: &*arena,
            }
        }
    }

    pub(in crate::payload::compress::dynamic::table) fn get(
        self,
        index: usize,
    ) -> Option<table::raw::Entry<'a, M>> {
        if index >= self.state().entries.len() {
            return None;
        }
        // SAFETY: the relative index is live in this borrow.
        Some(unsafe { self.read(index as u32) })
    }

    pub(in crate::payload::compress::dynamic::table) fn newest_size(self, count: usize) -> usize {
        if count == 0 {
            return 0;
        }
        let state = self.state();
        if count >= state.entries.len() {
            return state.entries.size() as usize;
        }
        // SAFETY: this nonempty proper suffix begins at a live relative index.
        let start = unsafe { self.read(count as u32 - 1) }.slot.start();
        let bytes = start.distance(state.entries.tail(), state.layout.arena_len);
        count * ENTRY_OVERHEAD + bytes as usize
    }

    /// # Safety
    /// The relative index must be live in this memory.
    unsafe fn read(self, relative: u32) -> table::raw::Entry<'a, M> {
        let state = self.state();
        let physical = state::position(state.layout.period, state.entries.front(), relative);
        // SAFETY: the caller admits a live relative index in this owner.
        unsafe { table::raw::Entry::read(self, relative, physical) }
    }
}

fn planes<M: mode::Kind>(
    layout: &Layout<M>,
    base: *mut u8,
) -> (*mut [M::Record], *mut [u8], *mut [u8]) {
    let ledger = layout.ledger_len as usize;
    let arena = layout.arena_start as usize;
    (
        ptr::slice_from_raw_parts_mut(base.cast(), ledger / size_of::<M::Record>()),
        ptr::slice_from_raw_parts_mut(base.wrapping_add(ledger), arena - ledger),
        ptr::slice_from_raw_parts_mut(base.wrapping_add(arena), layout.arena_len as usize),
    )
}

const _: () = {
    assert!(
        mem::align_of::<state::State<mode::Direct>>()
            >= mem::align_of::<<mode::Direct as mode::Private>::Record>()
    );
    assert!(
        mem::align_of::<state::State<mode::Staged>>()
            >= mem::align_of::<<mode::Staged as mode::Private>::Record>()
    );
    assert!(mem::size_of::<Storage<mode::Direct>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Storage<mode::Staged>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Memory<'static, mode::Direct>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Memory<'static, mode::Staged>>() == mem::size_of::<usize>());
};
