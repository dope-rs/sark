use layout::{Count, Layout, Node};
use o3::{
    alloc::tail,
    depot::{capacity, map::compact},
};

use crate::qpack::{self, ledger};

pub(super) mod layout;
pub(super) mod raw;

pub(super) const NONE: u32 = u32::MAX;
/// Both terminal links exceed every row of the bounded multi-plane allocation.
pub(super) const UNPUBLISHED: u32 = NONE - 1;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Section(pub(in crate::qpack::ledger::store) capacity::Count);

pub(super) struct Free {
    id: u64,
    section: Section,
    stream: Stream,
}

pub(super) struct Allocated {
    section: Section,
}

pub(crate) struct Occupied<'a>(raw::Row<&'a mut Store>);

impl Section {
    pub(super) const fn raw(self) -> u32 {
        self.0.raw()
    }
}

impl Occupied<'_> {
    pub(super) fn required(&self) -> u64 {
        self.0.view().count(Count::Required)
    }

    pub(crate) fn is_ready(&self, visible: u64) -> bool {
        self.required() <= visible
    }

    /// Consumes the native response's live unpublished head after queue admission.
    pub(crate) fn publish(mut self) {
        self.0.node(Node::Next, NONE);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Stream(pub(in crate::qpack::ledger::store) capacity::Count);

impl Stream {
    pub(super) const fn from_index(index: u32) -> Self {
        Self(capacity::Count::new(index))
    }
    pub(super) const fn raw(self) -> u32 {
        self.0.raw()
    }
}

#[derive(Clone, Copy)]
pub(super) struct Counts {
    required: u64,
    minimum: u64,
}

impl Counts {
    pub(super) const fn new(required: qpack::Reference, minimum: qpack::Reference) -> Self {
        Self {
            required: required.required().get(),
            minimum: minimum.absolute(),
        }
    }

    pub(super) const fn required(self) -> u64 {
        self.required
    }

    pub(super) const fn minimum(self) -> u64 {
        self.minimum
    }
}

pub(super) struct State {
    layout: Layout,
    pub(super) section_free: u32,
    pub(super) stream_free: u32,
    pub(super) heap_len: u32,
    pub(super) blocked_streams: u32,
    pub(super) blocked_heads: ledger::raw::Frontier,
}

#[derive(Clone)]
pub(crate) struct Plan {
    layout: Layout,
    allocation: compact::raw::Plan<State>,
}

pub(super) struct Store {
    bytes: tail::raw::Block<State, u8>,
}

impl Plan {
    pub(crate) fn new(capacity: usize) -> Result<Self, super::Error> {
        let capacity = capacity::Count::try_from(capacity)?;
        let layout = Layout::new(capacity)?;
        let memory = compact::raw::Plan::new(layout.index())?;
        Ok(Self {
            layout,
            allocation: memory,
        })
    }
}

impl Store {
    pub(super) fn header(&self) -> &State {
        tail::raw::View::new(&self.bytes).header()
    }
    pub(super) fn header_mut(&mut self) -> &mut State {
        self.bytes.header_mut()
    }
    fn layout(&self) -> &Layout {
        &self.header().layout
    }
    pub(super) fn capacity_raw(&self) -> u32 {
        self.layout().capacity_raw()
    }
    /// Admitted sections consume heap positions; initialization and retirement
    /// preserve the corresponding section and stream free lists.
    fn vacant(&self, id: u64) -> Option<Free> {
        let position = self.header().heap_len;
        if position >= self.capacity_raw() {
            return None;
        }
        Some(Free {
            id,
            section: Section(capacity::Count::new(self.header().section_free)),
            stream: Stream::from_index(self.header().stream_free),
        })
    }
}

const _: () = assert!(core::mem::size_of::<Store>() == core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Option<Store>>() == core::mem::size_of::<usize>());
