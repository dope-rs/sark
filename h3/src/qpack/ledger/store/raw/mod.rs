use core::{marker, ptr, slice};

use o3::{
    alloc::{self, tail},
    depot::{capacity, heap, map::keyed},
};

use crate::qpack::ledger::{
    self,
    store::{
        Allocated, Look, Occupied, Rows, Section, State, Store,
        layout::{Count, Node, Queue},
        seat::Seat,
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

impl<'a> Row<Look<'a>> {
    /// # Safety
    /// The position is in this heap's initialized prefix and names a live section.
    unsafe fn member(owner: Look<'a>, position: usize) -> Self {
        let index = unsafe { Self::new(owner, position as u32) }.node(Node::Heap);
        unsafe { Self::new(owner, index) }
    }

    fn read<T: Copy>(&self, plane: capacity::Count) -> T {
        let bytes = self.owner.bytes.as_ptr();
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

impl Row<Rows<'_>> {
    fn write<T: Copy>(&mut self, plane: capacity::Count, value: T) {
        let start = self.offset::<T>(plane);
        let bytes = self.owner.bytes.as_ptr();
        // SAFETY: each leaf owns this row's element in the matching typed plane.
        unsafe { ptr::write_unaligned(bytes.add(start).cast(), value) }
    }

    pub(in crate::qpack::ledger) fn view(&self) -> Row<Look<'_>> {
        Row {
            owner: self.owner.look(),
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

pub(in crate::qpack::ledger) fn look(store: &Store) -> Look<'_> {
    let view = tail::raw::View::new(&store.bytes);
    let head = view.header();
    let seats = head.layout.seats() * size_of::<Option<Seat>>();
    Look {
        head,
        bytes: ptr::NonNull::from(unsafe { view.as_slice().get_unchecked(seats..) }).cast(),
        loan: marker::PhantomData,
    }
}

pub(in crate::qpack::ledger) fn split(
    store: &mut Store,
) -> (Rows<'_>, keyed::Cells<&mut [Option<Seat>]>) {
    let (head, tail) = store.bytes.parts_mut();
    let count = head.layout.seats();
    unsafe {
        let (seats, rows) = tail.split_at_mut_unchecked(count * size_of::<Option<Seat>>());
        (
            Rows {
                head,
                bytes: ptr::NonNull::from(rows).cast(),
                loan: marker::PhantomData,
            },
            keyed::raw::Adopt::adopt(slice::from_raw_parts_mut(seats.as_mut_ptr().cast(), count)),
        )
    }
}

pub(in crate::qpack::ledger) fn deferred(
    store: &mut Store,
    section: Section,
    id: u64,
) -> Option<Occupied<'_>> {
    let store = split(store).0;
    let index = section.raw();
    if index >= store.capacity_raw() {
        return None;
    }
    // SAFETY: the index is within the initialized planes; only the unpublished
    // sentinel can own a live section reached by a native pending response.
    let row = unsafe { Row::new(store, index) };
    if row.view().node(Node::Next) != super::UNPUBLISHED {
        return None;
    }
    let owner = row.view().node(Node::Owner);
    // SAFETY: an unpublished section retains its live stream row.
    (unsafe { Row::new(row.owner.look(), owner) }.stream_id() == id).then_some(Occupied(row))
}

fn occupy(table: Table<'_, Allocated>) -> Occupied<'_> {
    let mut owner = table.store;
    let section = table.input.section;
    let spot = owner.header().heap_len;
    owner.header_mut().heap_len = spot + 1;
    let heap = Heap::new(&mut owner, spot);
    // SAFETY: consuming the allocation transfers this absent section and its spare position once.
    unsafe {
        let at = heap::raw::Source::rise(&heap, spot, heap.count(section.raw()));
        heap.put(at, section.raw());
    }
    Occupied(unsafe { Row::new(owner, section.raw()) })
}

fn retire(mut occupied: Occupied<'_>) {
    let previous = occupied.0.view().node(Node::BlockPrevious);
    if previous != super::NONE {
        // SAFETY: this published incoming edge belongs to this live section in the same store.
        unsafe {
            ledger::raw::Frontier::unlink(&mut occupied.0.owner, occupied.0.index, previous)
        };
    }
    let spot = occupied.0.view().node(Node::HeapPosition);
    let end = occupied.0.owner.header().heap_len - 1;
    occupied.0.owner.header_mut().heap_len = end;
    if spot != end {
        let heap = Heap::new(&mut occupied.0.owner, end);
        // SAFETY: this section retains the reverse position written at its last heap placement.
        unsafe {
            let last = heap.index(end);
            let at = heap::raw::Source::settle(&heap, spot, heap.count(last));
            heap.put(at, last);
        }
    }
    let free = occupied.0.owner.header().section_free;
    occupied.0.node(Node::Next, free);
    occupied.0.owner.header_mut().section_free = occupied.0.index;
}

fn release(store: &mut Rows<'_>, stream: super::Stream) {
    let free = store.header().stream_free;
    // SAFETY: native removal transfers this exact initialized stream row
    // after directory membership and its last section have been retired.
    let mut row = unsafe { Row::new(store.lend(), stream.raw()) };
    row.queue(Queue::Head, free);
    store.header_mut().stream_free = stream.raw();
}

struct Heap<'a> {
    bytes: ptr::NonNull<u8>,
    heap: usize,
    spot: usize,
    rank: usize,
    len: u32,
    loan: marker::PhantomData<&'a mut Store>,
}

impl<'a> Heap<'a> {
    fn new(store: &'a mut Rows<'_>, len: u32) -> Self {
        let layout = store.layout();
        let heap = layout.node(Node::Heap).raw() as usize;
        let spot = layout.node(Node::HeapPosition).raw() as usize;
        let rank = layout.count(Count::Minimum).raw() as usize;
        Self {
            bytes: store.bytes,
            heap,
            spot,
            rank,
            len,
            loan: marker::PhantomData,
        }
    }

    unsafe fn index(&self, spot: u32) -> u32 {
        unsafe { self.bytes.add(self.heap + spot as usize * 4).cast().read_unaligned() }
    }

    unsafe fn count(&self, index: u32) -> u64 {
        unsafe { self.bytes.add(self.rank + index as usize * 8).cast().read_unaligned() }
    }

    unsafe fn put(&self, spot: u32, index: u32) {
        unsafe {
            self.bytes.add(self.heap + spot as usize * 4).cast().write_unaligned(index);
            self.bytes.add(self.spot + index as usize * 4).cast().write_unaligned(spot);
        }
    }
}

impl heap::raw::Source for Heap<'_> {
    type Rank<'a>
        = u64
    where
        Self: 'a;

    fn len(&self) -> u32 {
        self.len
    }

    unsafe fn rank(&self, spot: u32) -> u64 {
        unsafe { self.count(self.index(spot)) }
    }

    unsafe fn shift(&self, from: u32, to: u32) {
        unsafe { self.put(to, self.index(from)) }
    }
}

pub(in crate::qpack::ledger) fn minimum(store: Look<'_>) -> Option<u64> {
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
        bytes: plan.allocation.try_allocate()?.repeat(state, 0),
    };
    let mut rows = split(&mut store).0;
    let capacity = rows.capacity_raw();
    for index in 0..capacity {
        let next = if u64::from(index) + 1 < u64::from(capacity) {
            index + 1
        } else {
            super::NONE
        };
        // SAFETY: iteration proves this row belongs to the exact allocated
        // plane extent, before any free list or occupied index is exposed.
        let mut row = unsafe { Row::new(rows.lend(), index) };
        row.node(Node::Next, next);
        row.queue(Queue::Head, next);
    }
    Ok(store)
}
