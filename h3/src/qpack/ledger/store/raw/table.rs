use ledger::store;
use o3::{
    alloc::tail,
    depot::{self, map, map::compact},
};
use store::layout::{Count, Node, Queue};

use crate::qpack::{self, ledger, stream};

pub(in crate::qpack::ledger) struct Table<'a, I> {
    pub(super) ledger: &'a mut ledger::Ledger,
    pub(super) input: I,
}

impl<'a> Table<'a, store::Free> {
    pub(in crate::qpack::ledger) fn vacant(
        ledger: &'a mut ledger::Ledger,
        id: u64,
    ) -> Option<Self> {
        let input = ledger.store.vacant(id)?;
        Some(Self { ledger, input })
    }

    pub(in crate::qpack::ledger) fn state(slot: &compact::Entry<Self>) -> (u32, u32) {
        match slot {
            compact::Entry::Occupied(occupied) => {
                let value = occupied.value();
                (
                    super::Row::stream(&value).queue(Queue::Blocking),
                    value.owner().ledger.store.header().blocked_streams,
                )
            }
            compact::Entry::Vacant(owner) => (0, owner.ledger.store.header().blocked_streams),
        }
    }

    pub(in crate::qpack::ledger) fn apply(
        slot: compact::Entry<Self>,
        counts: store::Counts,
        blocking: u32,
        bucket: Option<ledger::raw::Bucket>,
        active: Option<u32>,
        visible: bool,
    ) {
        let table = match slot {
            compact::Entry::Occupied(occupied) => Self::append(occupied, counts, blocking, visible),
            compact::Entry::Vacant(owner) => owner.insert(counts, blocking, visible),
        };
        table.commit(bucket, active);
    }

    fn acquire(
        &mut self,
        counts: store::Counts,
        stream: store::Stream,
        visible: bool,
    ) -> store::Allocated {
        let section = self.input.section;
        let store = &mut self.ledger.store;
        // SAFETY: only Table<Free> calls this leaf, while retaining the exact
        // admission owner; its vacant section has not been visible or reused.
        let mut row = unsafe { super::Row::new(&mut *store, section.raw()) };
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
        occupied: compact::Found<Self>,
        counts: store::Counts,
        blocking: u32,
        visible: bool,
    ) -> Table<'a, store::Allocated> {
        let value = occupied.value();
        let stream = value.index() as u32;
        let tail = super::Row::stream(&value).queue(Queue::Tail);
        let mut owner = occupied.into_owner();
        let input = owner.acquire(counts, store::Stream::from_index(stream), visible);
        let store = &mut owner.ledger.store;
        // SAFETY: the occupied stream retains its live tail and exact owner;
        // admission has initialized the new section before this link publishes it.
        unsafe { super::Row::new(&mut *store, tail) }.node(Node::Next, input.section.raw());
        let mut row = unsafe { super::Row::new(store, stream) };
        row.queue(Queue::Tail, input.section.raw());
        row.queue(Queue::Blocking, blocking);
        Table {
            ledger: owner.ledger,
            input,
        }
    }

    fn insert(
        mut self,
        counts: store::Counts,
        blocking: u32,
        visible: bool,
    ) -> Table<'a, store::Allocated> {
        use compact::Insert as _;
        let stream = self.input.stream;
        let input = self.acquire(counts, stream, visible);
        let store = &mut self.ledger.store;
        // SAFETY: this Table retains its admitted free stream row and owner.
        let mut row = unsafe { super::Row::new(&mut *store, stream.raw()) };
        let next = row.view().queue(Queue::Head);
        row.stream_id(self.input.id);
        row.queue(Queue::Head, input.section.raw());
        row.queue(Queue::Tail, input.section.raw());
        row.queue(Queue::Blocking, blocking);
        store.header_mut().stream_free = next;
        Table {
            ledger: self.ledger,
            input: (stream, input),
        }
        .insert()
    }
}

impl Table<'_, store::Allocated> {
    fn commit(self, bucket: Option<ledger::raw::Bucket>, active: Option<u32>) {
        let occupied = super::occupy(self);
        if let Some(active) = active {
            occupied.0.owner.header_mut().blocked_streams = active;
        }
        if let Some(bucket) = bucket {
            // SAFETY: the allocated section has just entered this store and has no frontier links.
            unsafe { ledger::raw::Frontier::link(occupied.0.owner, occupied.0.index, bucket) };
        }
    }
}

impl<'a> Table<'a, ()> {
    pub(in crate::qpack::ledger) fn lookup(
        ledger: &'a mut ledger::Ledger,
        id: u64,
    ) -> Option<compact::Found<Self>> {
        use compact::Access as _;
        Self { ledger, input: () }.find(map::Hasher::hash(&qpack::StreamHash, &id), &id)
    }

    fn first(found: &compact::Found<Self>) -> u32 {
        super::Row::stream(&found.value()).queue(Queue::Head)
    }

    pub(in crate::qpack::ledger) fn initial(found: compact::Found<Self>) -> store::Occupied<'a> {
        let head = Self::first(&found);
        let table = found.into_owner();
        // SAFETY: consuming Found preserves the stream's live head in this same store.
        store::Occupied(unsafe { super::Row::new(&mut table.ledger.store, head) })
    }

    pub(in crate::qpack::ledger) fn acknowledge(
        mut found: compact::Found<Self>,
        id: u64,
        received: u64,
    ) -> Result<u64, stream::Error> {
        let stream = found.value().index() as u32;
        let first = Self::first(&found);
        // SAFETY: only section and queue metadata are updated under this Found loan;
        // the indexed stream's identity and hash stay fixed throughout.
        let store = &mut unsafe { compact::raw::Write::owner_mut(&mut found) }
            .ledger
            .store;
        let head = store::Occupied(unsafe { super::Row::new(&mut *store, first) });
        let next = head.0.view().node(Node::Next);
        if next == store::UNPUBLISHED {
            return Err(stream::Error::UnknownSection { stream_id: id });
        }
        let required = head.required();
        super::retire(head);
        let ledger = if next == store::NONE {
            found.remove()
        } else {
            unsafe { super::Row::new(store, stream) }.queue(Queue::Head, next);
            found.into_owner().ledger
        };
        ledger.advance(ledger::Advance::at_least(received, required));
        Ok(required)
    }

    pub(in crate::qpack::ledger) fn cancel(mut found: compact::Found<Self>) {
        let mut first = Self::first(&found);
        // SAFETY: no other borrower can observe an intermediate head while the
        // entire indexed stream is retired under this exclusive Found loan.
        let store = &mut unsafe { compact::raw::Write::owner_mut(&mut found) }
            .ledger
            .store;
        loop {
            let head = store::Occupied(unsafe { super::Row::new(&mut *store, first) });
            first = head.0.view().node(Node::Next);
            super::retire(head);
            if first >= store::UNPUBLISHED {
                break;
            }
        }
        found.remove();
    }
}

unsafe impl<I> compact::raw::Read for Table<'_, I> {
    fn layout(&self) -> compact::Layout {
        self.ledger.store.layout().index()
    }
    fn bytes(&self) -> &[u8] {
        tail::raw::View::new(&self.ledger.store.bytes).as_slice()
    }
}

unsafe impl<I> compact::raw::Source for Table<'_, I> {
    fn hash(value: compact::Value<'_, Self>) -> u64 {
        map::Hasher::hash(
            &qpack::StreamHash,
            &<Self as compact::raw::Query>::get(value),
        )
    }
}

unsafe impl<I> compact::raw::Query for Table<'_, I> {
    type Item = u64;
    fn get(value: compact::Value<'_, Self>) -> Self::Item {
        super::Row::stream(&value).stream_id()
    }
}

unsafe impl<I> compact::raw::Write for Table<'_, I> {
    unsafe fn bytes_mut(&mut self) -> &mut [u8] {
        self.ledger.store.bytes.as_mut_slice()
    }
}

unsafe impl<'a> compact::raw::Remove for Table<'a, ()> {
    type Output = &'a mut ledger::Ledger;
    fn removed(removed: compact::Removed<Self>) -> Self::Output {
        let stream = removed.value().index() as u32;
        let owner = unsafe { compact::raw::Remove::into_owner(removed) };
        let store = &mut owner.ledger.store;
        let free = store.header().stream_free;
        // SAFETY: native removal transfers this exact initialized stream row
        // after directory membership and its last section have been retired.
        let mut row = unsafe { super::Row::new(&mut *store, stream) };
        row.queue(Queue::Head, free);
        store.header_mut().stream_free = stream;
        owner.ledger
    }
}

unsafe impl<'a> compact::raw::Insert for Table<'a, (store::Stream, store::Allocated)> {
    type Output = Table<'a, store::Allocated>;
    fn input(&self) -> compact::Value<'_, Self> {
        unsafe { compact::Value::new(depot::raw::Proof::new((self, self.input.0.raw()))) }
    }
    unsafe fn inserted(self) -> Self::Output {
        Table {
            ledger: self.ledger,
            input: self.input.1,
        }
    }
}

const _: () = {
    assert!(size_of::<Table<'static, ()>>() == size_of::<&mut ledger::Ledger>());
    assert!(size_of::<Table<'static, store::Allocated>>() == 16);
};
