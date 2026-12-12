use ledger::store;
use o3::depot::map::{self, keyed::inline};
use store::{
    layout::{Count, Node, Queue},
    seat::{Id, Seat, Slot},
};

use crate::qpack::{ledger, stream};

pub(in crate::qpack::ledger) struct Table<'a, I> {
    pub(super) store: store::Rows<'a>,
    pub(super) input: I,
}

impl<'a> Table<'a, store::Free> {
    pub(in crate::qpack::ledger) fn vacant(store: store::Rows<'a>) -> Option<Self> {
        let input = store.vacant()?;
        Some(Self { store, input })
    }

    pub(in crate::qpack::ledger) fn state(&self, slot: &Slot<'_>) -> (u32, u32) {
        let blocked = self.store.header().blocked_streams;
        match slot {
            Slot::Held(stream) => (
                unsafe { super::Row::new(self.store.look(), stream.raw()) }.queue(Queue::Blocking),
                blocked,
            ),
            Slot::Open(_) => (0, blocked),
        }
    }

    pub(in crate::qpack::ledger) fn apply(
        self,
        slot: Slot<'_>,
        counts: store::Counts,
        blocking: u32,
        bucket: Option<ledger::raw::Bucket>,
        active: Option<u32>,
        visible: bool,
    ) -> store::Section {
        let table = match slot {
            Slot::Held(stream) => self.append(stream, counts, blocking, visible),
            Slot::Open(free) => self.insert(free, counts, blocking, visible),
        };
        table.commit(bucket, active)
    }

    fn acquire(
        &mut self,
        counts: store::Counts,
        stream: store::Stream,
        visible: bool,
    ) -> store::Allocated {
        let section = self.input.section;
        let store = &mut self.store;
        // SAFETY: only Table<Free> calls this leaf, while retaining the exact
        // admission owner; its vacant section has not been visible or reused.
        let mut row = unsafe { super::Row::new(store.lend(), section.raw()) };
        let next = row.view().node(Node::Next);
        row.node(
            Node::Next,
            if visible {
                store::NONE
            } else {
                store::UNPUBLISHED
            },
        );
        row.node(Node::Owner, stream.raw());
        row.node(Node::BlockPrevious, store::NONE);
        row.count(Count::Required, counts.required());
        row.count(Count::Minimum, counts.minimum());
        store.header_mut().section_free = next;
        store::Allocated { section }
    }

    fn append(
        mut self,
        stream: store::Stream,
        counts: store::Counts,
        blocking: u32,
        visible: bool,
    ) -> Table<'a, store::Allocated> {
        let tail = unsafe { super::Row::new(self.store.look(), stream.raw()) }.queue(Queue::Tail);
        let input = self.acquire(counts, stream, visible);
        let mut store = self.store;
        // SAFETY: the occupied stream retains its live tail and exact owner;
        // admission has initialized the new section before this link publishes it.
        unsafe { super::Row::new(store.lend(), tail) }.node(Node::Next, input.section.raw());
        let mut row = unsafe { super::Row::new(store.lend(), stream.raw()) };
        row.queue(Queue::Tail, input.section.raw());
        row.queue(Queue::Blocking, blocking);
        Table { store, input }
    }

    fn insert(
        mut self,
        free: inline::Vacant<'_, Seat, Id, ()>,
        counts: store::Counts,
        blocking: u32,
        visible: bool,
    ) -> Table<'a, store::Allocated> {
        let stream = self.input.stream;
        let input = self.acquire(counts, stream, visible);
        let mut store = self.store;
        // SAFETY: this Table retains its admitted free stream row and owner.
        let mut row = unsafe { super::Row::new(store.lend(), stream.raw()) };
        let next = row.view().queue(Queue::Head);
        row.stream_id(free.key().0);
        row.queue(Queue::Head, input.section.raw());
        row.queue(Queue::Tail, input.section.raw());
        row.queue(Queue::Blocking, blocking);
        store.header_mut().stream_free = next;
        free.insert(stream);
        Table { store, input }
    }
}

impl Table<'_, store::Allocated> {
    fn commit(self, bucket: Option<ledger::raw::Bucket>, active: Option<u32>) -> store::Section {
        let section = self.input.section;
        let mut occupied = super::occupy(self);
        if let Some(active) = active {
            occupied.0.owner.header_mut().blocked_streams = active;
        }
        if let Some(bucket) = bucket {
            // SAFETY: the allocated section has just entered this store and has no frontier links.
            unsafe {
                ledger::raw::Frontier::link(&mut occupied.0.owner, occupied.0.index, bucket)
            };
        }
        section
    }
}

impl<'a> Table<'a, inline::Occupied<'a, Seat, ()>> {
    pub(in crate::qpack::ledger) fn lookup(store: &'a mut store::Store, id: u64) -> Option<Self> {
        let (store, seats) = super::split(store);
        match seats.into_entry(Id(id)) {
            map::Entry::Occupied(input) => Some(Self { store, input }),
            map::Entry::Vacant(_) => None,
        }
    }

    fn first(&self) -> u32 {
        let stream = self.input.get().stream();
        unsafe { super::Row::new(self.store.look(), stream.raw()) }.queue(Queue::Head)
    }

    pub(in crate::qpack::ledger) fn acknowledge(
        self,
        id: u64,
        received: u64,
    ) -> Result<u64, stream::Error> {
        let first = self.first();
        let Self { mut store, input } = self;
        let stream = input.get().stream();
        let head = store::Occupied(unsafe { super::Row::new(store.lend(), first) });
        let next = head.0.view().node(Node::Next);
        if next == store::UNPUBLISHED {
            return Err(stream::Error::UnknownSection { stream_id: id });
        }
        let required = head.required();
        super::retire(head);
        if next == store::NONE {
            input.clear();
            super::release(&mut store, stream);
        } else {
            unsafe { super::Row::new(store.lend(), stream.raw()) }.queue(Queue::Head, next);
        }
        ledger::raw::Frontier::advance(&mut store, ledger::Advance::at_least(received, required));
        Ok(required)
    }

    pub(in crate::qpack::ledger) fn cancel(self) {
        let mut first = self.first();
        let Self { mut store, input } = self;
        let stream = input.get().stream();
        loop {
            let head = store::Occupied(unsafe { super::Row::new(store.lend(), first) });
            first = head.0.view().node(Node::Next);
            super::retire(head);
            if first >= store::UNPUBLISHED {
                break;
            }
        }
        input.clear();
        super::release(&mut store, stream);
    }
}

const _: () = assert!(size_of::<Table<'static, store::Allocated>>() == 24);
