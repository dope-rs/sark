use core::mem;

use o3::base::num::bounded;

use crate::qpack::ledger::{
    Advance,
    store::{
        self, NONE, Rows,
        layout::{Count, Node, Queue},
    },
};

#[repr(transparent)]
pub(super) struct Frontier([u32; u64::BITS as usize + 1]);

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(super) struct Bucket(bounded::raw::U32<0, { u64::BITS }>);

impl Bucket {
    pub(super) fn after(frontier: u64, key: u64) -> Option<Self> {
        if key > frontier {
            Some(Self::new(frontier, key))
        } else {
            None
        }
    }

    fn new(frontier: u64, key: u64) -> Self {
        Self::from_raw(u64::BITS - (frontier ^ key).leading_zeros())
    }
    fn from_raw(raw: u32) -> Self {
        Self(bounded::raw::U32::clamp(raw as usize))
    }
    /// Only keys above the frontier are linked, so bucket zero stays empty.
    fn iter(frontier: u64, key: u64) -> impl Iterator<Item = Self> {
        (1..=Self::new(frontier, key).0.get()).map(Self::from_raw)
    }
    fn link(self) -> u32 {
        NONE - 1 - self.0.get()
    }
}

impl Frontier {
    pub(super) const fn new() -> Self {
        Self([NONE; _])
    }
    fn get_mut(&mut self, bucket: Bucket) -> &mut u32 {
        // SAFETY: Bucket retains the inclusive 0..=u64::BITS bound of this array.
        unsafe { self.0.get_unchecked_mut(bucket.0.into_usize()) }
    }
    /// # Safety
    /// This live section owns the specified incoming frontier edge in this store.
    pub(super) unsafe fn unlink(store: &mut Rows<'_>, section: u32, previous: u32) {
        let row = unsafe { store::raw::Row::new(store.look(), section) };
        let next = row.node(Node::BlockNext);
        let stream = row.node(Node::Owner);
        if previous < store.capacity_raw() {
            // SAFETY: this member's incoming edge names its live predecessor in the same store.
            unsafe { store::raw::Row::new(store.lend(), previous) }.node(Node::BlockNext, next);
        } else {
            let bucket = Bucket::from_raw(NONE - 1 - previous);
            *store.header_mut().blocked_heads.get_mut(bucket) = next;
        }
        if next != NONE {
            // SAFETY: this live successor inherits the removed member's incoming edge.
            unsafe { store::raw::Row::new(store.lend(), next) }.node(Node::BlockPrevious, previous);
        }
        unsafe { Self::unblock(store, stream) };
    }

    /// Drain each affected chain under one owner loan, then relocate or retire
    /// each membership without per-node predecessor splices.
    pub(super) fn advance(store: &mut Rows<'_>, advance: Advance) {
        let Advance { previous, received } = advance;
        if previous == received || store.header().blocked_streams == 0 {
            return;
        }
        for bucket in Bucket::iter(previous, received) {
            let mut next = mem::replace(store.header_mut().blocked_heads.get_mut(bucket), NONE);
            while next != NONE {
                // SAFETY: the drained head and its initialized successor chain
                // retain this owner. Each Next edge is consumed once; incoming
                // edges are rebuilt when the corresponding section is relocated.
                let section = next;
                let mut row = unsafe { store::raw::Row::new(store.lend(), section) };
                let required = row.view().count(Count::Required);
                next = row.view().node(Node::BlockNext);
                if required > received {
                    unsafe { Self::link(store, section, Bucket::new(received, required)) };
                } else {
                    let stream = row.view().node(Node::Owner);
                    row.node(Node::BlockPrevious, NONE);
                    unsafe { Self::unblock(store, stream) };
                }
            }
        }
    }

    /// # Safety
    /// The section is live in this store and detached from every bucket.
    /// The bounded 60-byte row layout keeps its index below the bucket tags.
    pub(super) unsafe fn link(store: &mut Rows<'_>, section: u32, bucket: Bucket) {
        let head = mem::replace(store.header_mut().blocked_heads.get_mut(bucket), section);
        let mut row = unsafe { store::raw::Row::new(store.lend(), section) };
        row.node(Node::BlockPrevious, bucket.link());
        row.node(Node::BlockNext, head);
        if head != NONE {
            // SAFETY: the original bucket's live head retains the same owner;
            // publication transfers its incoming edge to this new section.
            unsafe { store::raw::Row::new(store.lend(), head) }.node(Node::BlockPrevious, section);
        }
    }

    /// The consumed membership contributes one blocked section to this live stream.
    unsafe fn unblock(store: &mut Rows<'_>, stream: u32) {
        let mut row = unsafe { store::raw::Row::new(store.lend(), stream) };
        let blocking = row.view().queue(Queue::Blocking) - 1;
        row.queue(Queue::Blocking, blocking);
        if blocking == 0 {
            store.header_mut().blocked_streams -= 1;
        }
    }
}

const _: () = assert!(core::mem::size_of::<Frontier>() == 65 * core::mem::size_of::<u32>());
