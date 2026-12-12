use o3::depot::{capacity, map};

use crate::qpack::ledger::{self, store::seat::Seat};

#[derive(Clone, Copy)]
pub(in crate::qpack::ledger) enum Node {
    Next,
    Owner,
    HeapPosition,
    Heap,
    BlockPrevious,
    BlockNext,
}

#[derive(Clone, Copy)]
pub(in crate::qpack::ledger) enum Count {
    Required,
    Minimum,
}

#[derive(Clone, Copy)]
pub(in crate::qpack::ledger) enum Queue {
    Head,
    Tail,
    Blocking,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Layout {
    capacity: capacity::Count,
    nodes: [capacity::Count; 6],
    counts: [capacity::Count; 2],
    pub(in crate::qpack::ledger::store) stream_id: capacity::Count,
    queues: [capacity::Count; 3],
    seats: usize,
}

impl Layout {
    pub(super) fn new(capacity: capacity::Count) -> Result<(Self, usize), ledger::Error> {
        let count = capacity.get();
        let mut cursor = Cursor(0);
        let nodes = cursor.planes(count, size_of::<u32>())?;
        let counts = cursor.planes(count, size_of::<u64>())?;
        let ids = cursor.plane(count, size_of::<u64>())?;
        let queues = cursor.planes(count, size_of::<u32>())?;
        let seats = map::Plan::new(count)?.buckets().max(1);
        let mut whole = Cursor(0);
        whole.plane(seats, size_of::<Option<Seat>>())?;
        whole.plane(cursor.0, size_of::<u8>())?;
        let len = whole.0;
        capacity::Count::try_from(len).map_err(|error| ledger::Error::Length {
            len: error.requested(),
        })?;
        Ok((
            Self {
                capacity,
                nodes,
                counts,
                stream_id: ids,
                queues,
                seats,
            },
            len,
        ))
    }

    pub(super) const fn capacity(&self) -> usize {
        self.capacity.get()
    }

    pub(super) const fn capacity_raw(&self) -> u32 {
        self.capacity.raw()
    }

    pub(super) const fn node(&self, plane: Node) -> capacity::Count {
        self.nodes[plane as usize]
    }

    pub(super) const fn count(&self, plane: Count) -> capacity::Count {
        self.counts[plane as usize]
    }

    pub(super) const fn queue_start(&self, plane: Queue) -> capacity::Count {
        self.queues[plane as usize]
    }

    pub(super) const fn seats(&self) -> usize {
        self.seats
    }
}

#[derive(Clone, Copy)]
struct Cursor(usize);

impl Cursor {
    fn plane(&mut self, capacity: usize, width: usize) -> Result<capacity::Count, ledger::Error> {
        let offset = self.0;
        let failed = ledger::Error::Plane {
            offset,
            capacity,
            width,
        };
        let Ok(start) = capacity::Count::try_from(offset) else {
            return Err(failed);
        };
        let bytes = capacity.checked_mul(width).ok_or(failed)?;
        self.0 = offset.checked_add(bytes).ok_or(failed)?;
        Ok(start)
    }

    fn planes<const N: usize>(
        &mut self,
        capacity: usize,
        width: usize,
    ) -> Result<[capacity::Count; N], ledger::Error> {
        let mut planes = [capacity::Count::EMPTY; N];
        for plane in &mut planes {
            *plane = self.plane(capacity, width)?;
        }
        Ok(planes)
    }
}
