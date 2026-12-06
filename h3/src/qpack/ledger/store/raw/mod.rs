use core::{cmp::Ordering, ptr};

use o3::{
    alloc::{self, tail},
    depot::{capacity, heap, map::compact},
};

use crate::qpack::ledger::{
    self,
    store::{
        Allocated, Occupied, Section, State, Store,
        layout::{Count, Node, Queue},
    },
};

mod table;

pub(in crate::qpack::ledger) use table::Table;

/// A physical row retains the allocation that admitted its index.
pub(in crate::qpack::ledger) struct Row<S> {
    owner: S,
    index: u32,
}

impl<S> Row<S> {
    /// # Safety
    /// The index is below this store's admitted capacity for the entire loan.
    pub(in crate::qpack::ledger) unsafe fn new(owner: S, index: u32) -> Self {
        Self { owner, index }
    }

    fn offset<T>(&self, plane: capacity::Count) -> usize {
        const { assert!(usize::BITS >= u32::BITS) };
        (u64::from(plane.raw()) + u64::from(self.index) * size_of::<T>() as u64) as usize
    }
}

impl<'a> Row<&'a Store> {
    fn stream<I>(value: &'a compact::Value<'_, Table<'_, I>>) -> Self {
        // SAFETY: the directory value lends the store and its initialized stream index together.
        unsafe { Self::new(&value.owner().ledger.store, value.index() as u32) }
    }

    /// # Safety
    /// The position is in this heap's initialized prefix and names a live section.
    unsafe fn member(owner: &'a Store, position: usize) -> Self {
        let index = unsafe { Self::new(owner, position as u32) }.node(Node::Heap);
        unsafe { Self::new(owner, index) }
    }

    fn read<T: Copy>(&self, plane: capacity::Count) -> T {
        let bytes = tail::raw::View::new(&self.owner.bytes).as_slice().as_ptr();
        // SAFETY: each leaf pairs an admitted plane with its exact element type.
        unsafe { ptr::read_unaligned(bytes.add(self.offset::<T>(plane)).cast()) }
    }

    pub(in crate::qpack::ledger) fn node(&self, plane: Node) -> u32 {
        self.read(self.owner.layout().node(plane))
    }

    pub(in crate::qpack::ledger) fn count(&self, plane: Count) -> u64 {
        self.read(self.owner.layout().count(plane))
    }

    pub(in crate::qpack::ledger) fn queue(&self, plane: Queue) -> u32 {
        self.read(self.owner.layout().queue_start(plane))
    }

    fn stream_id(&self) -> u64 {
        self.read(self.owner.layout().stream_id)
    }
}

impl Row<&mut Store> {
    fn write<T: Copy>(&mut self, plane: capacity::Count, value: T) {
        let start = self.offset::<T>(plane);
        let bytes = self.owner.bytes.as_mut_slice().as_mut_ptr();
        // SAFETY: each leaf owns this row's element in the matching typed plane.
        unsafe { ptr::write_unaligned(bytes.add(start).cast(), value) }
    }

    pub(in crate::qpack::ledger) fn view(&self) -> Row<&Store> {
        Row {
            owner: self.owner,
            index: self.index,
        }
    }

    pub(in crate::qpack::ledger) fn node(&mut self, plane: Node, value: u32) {
        self.write(self.owner.layout().node(plane), value);
    }

    fn count(&mut self, plane: Count, value: u64) {
        self.write(self.owner.layout().count(plane), value);
    }

    pub(in crate::qpack::ledger) fn queue(&mut self, plane: Queue, value: u32) {
        self.write(self.owner.layout().queue_start(plane), value);
    }

    fn stream_id(&mut self, value: u64) {
        self.write(self.owner.layout().stream_id, value);
    }
}

fn occupy(table: Table<'_, Allocated>) -> Occupied<'_> {
    let owner = &mut table.ledger.store;
    let section = table.input.section;
    // SAFETY: consuming the allocation transfers this absent section and its spare position once.
    unsafe { heap::raw::Source::append(owner, section) };
    Occupied(unsafe { Row::new(owner, section.raw()) })
}

fn retire(mut occupied: Occupied<'_>) {
    let previous = occupied.0.view().node(Node::BlockPrevious);
    if previous != super::NONE {
        // SAFETY: this published incoming edge belongs to this live section in the same store.
        unsafe {
            ledger::raw::Frontier::unlink(&mut *occupied.0.owner, occupied.0.index, previous)
        };
    }
    let position = occupied.0.view().node(Node::HeapPosition) as usize;
    // SAFETY: this section retains the reverse position written at its last heap placement.
    unsafe { heap::raw::Source::remove(&mut *occupied.0.owner, position) };
    let free = occupied.0.owner.header().section_free;
    occupied.0.node(Node::Next, free);
    occupied.0.owner.header_mut().section_free = occupied.0.index;
}

// SAFETY: only the initialized heap prefix owns sections. Each placement publishes its
// reciprocal position. Rows outside the prefix are never interpreted as heap members.
unsafe impl heap::raw::Source for Store {
    type Value = Section;

    fn len(&self) -> u32 {
        self.header().heap_len
    }

    unsafe fn len_mut(&mut self) -> &mut u32 {
        &mut self.header_mut().heap_len
    }

    unsafe fn compare(&self, position: usize, value: &Section) -> Ordering {
        let left = unsafe { Row::new(self, value.raw()) }.count(Count::Minimum);
        let right = unsafe { Row::member(self, position) }.count(Count::Minimum);
        left.cmp(&right)
    }

    unsafe fn compare_at(&self, left: usize, right: usize) -> Ordering {
        let left = unsafe { Row::member(self, left) }.count(Count::Minimum);
        let right = unsafe { Row::member(self, right) }.count(Count::Minimum);
        left.cmp(&right)
    }

    unsafe fn read<const REMOVE: bool>(&mut self, position: usize) -> Section {
        let row = unsafe { Row::member(self, position) };
        Section(capacity::Count::new(row.index))
    }

    unsafe fn shift(&mut self, source: usize, target: usize) {
        let section = unsafe { self.read::<false>(source) };
        unsafe { self.write::<true>(target, section) };
    }

    unsafe fn write<const PLACE: bool>(&mut self, position: usize, section: Section) {
        unsafe { Row::new(&mut *self, position as u32) }.node(Node::Heap, section.raw());
        if PLACE {
            unsafe { Row::new(self, section.raw()) }.node(Node::HeapPosition, position as u32);
        }
    }
}

pub(in crate::qpack::ledger) fn minimum(store: &Store) -> Option<u64> {
    if store.header().heap_len == 0 {
        return None;
    }
    // SAFETY: a nonempty heap owns a live section at its root.
    Some(unsafe { Row::member(store, 0) }.count(Count::Minimum))
}

pub(in crate::qpack::ledger) fn allocate(plan: super::Plan) -> Result<Store, alloc::Error> {
    let free = if plan.layout.capacity() == 0 {
        super::NONE
    } else {
        0
    };
    let state = State {
        layout: plan.layout,
        section_free: free,
        stream_free: free,
        heap_len: 0,
        blocked_streams: 0,
        blocked_heads: ledger::raw::Frontier::new(),
    };
    let mut store = Store {
        bytes: plan.allocation.try_allocate(state)?,
    };
    let capacity = store.capacity_raw();
    for index in 0..capacity {
        let next = if u64::from(index) + 1 < u64::from(capacity) {
            index + 1
        } else {
            super::NONE
        };
        // SAFETY: iteration proves this row belongs to the exact allocated
        // plane extent, before any free list or occupied index is exposed.
        let mut row = unsafe { Row::new(&mut store, index) };
        row.node(Node::Next, next);
        row.queue(Queue::Head, next);
    }
    Ok(store)
}
