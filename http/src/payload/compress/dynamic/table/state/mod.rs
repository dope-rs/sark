use std::num;

use crate::payload::compress::dynamic::{ENTRY_OVERHEAD, mode, plan::layout, table};

pub(super) mod sealed;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::payload::compress::dynamic) struct Row(num::NonZero<u32>);

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::payload::compress::dynamic) struct Place(u32);

impl Row {
    pub(in crate::payload::compress::dynamic) const FIRST: Self = Self(num::NonZero::<u32>::MIN);

    pub(in crate::payload::compress::dynamic) const fn nth(ordinal: u32) -> Self {
        Self(Self::FIRST.0.saturating_add(ordinal))
    }

    pub(in crate::payload::compress::dynamic) const fn link(code: u32) -> Option<Self> {
        match num::NonZero::new(code) {
            Some(code) => Some(Self(code)),
            None => None,
        }
    }

    pub(in crate::payload::compress::dynamic) const fn code(self) -> u32 {
        self.0.get()
    }

    pub(in crate::payload::compress::dynamic) const fn place(self) -> Place {
        Place(self.0.get())
    }

    pub(in crate::payload::compress::dynamic) const fn older(
        self,
        by: u32,
        period: num::NonZero<u32>,
    ) -> Place {
        let code = self.0.get() + by;
        Place(if code > period.get() {
            code - period.get()
        } else {
            code
        })
    }

    pub(in crate::payload::compress::dynamic) const fn since(
        self,
        front: Self,
        period: num::NonZero<u32>,
    ) -> u32 {
        let code = self.0.get();
        let front = front.0.get();
        if code >= front {
            code - front
        } else {
            code + period.get() - front
        }
    }
}

impl Place {
    pub(in crate::payload::compress::dynamic) const fn index(self) -> usize {
        self.0 as usize - 1
    }

    pub(in crate::payload::compress::dynamic) const fn is_row(self, row: Row) -> bool {
        self.0 == row.0.get()
    }

    pub(in crate::payload::compress::dynamic) const fn newer(
        self,
        period: num::NonZero<u32>,
    ) -> Row {
        Row(match num::NonZero::new(self.0 - 1) {
            Some(code) => code,
            None => period,
        })
    }
}

pub(in crate::payload::compress::dynamic) struct State<M: mode::Kind> {
    pub(in crate::payload::compress::dynamic) layout: layout::Layout<M>,
    pub(in crate::payload::compress::dynamic) entries: Entries,
    pub(in crate::payload::compress::dynamic) hash: M::Hash,
    pub(in crate::payload::compress::dynamic) insert: M::Insert,
}

pub(in crate::payload::compress::dynamic) struct Entries {
    front: Row,
    len: u32,
    tail: table::raw::Cursor,
    size: u32,
    limit: u32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::payload::compress::dynamic) struct Size(u32);

impl<M: mode::Kind> State<M> {
    pub(in crate::payload::compress::dynamic) fn new(
        layout: layout::Layout<M>,
        limit: usize,
        hash: M::Hash,
        insert: M::Insert,
    ) -> Self {
        let limit = limit.min(layout.capacity()) as u32;
        Self {
            layout,
            entries: Entries {
                front: Row::FIRST,
                len: 0,
                tail: table::raw::Cursor::ZERO,
                size: 0,
                limit,
            },
            hash,
            insert,
        }
    }

    pub(in crate::payload::compress::dynamic::table) fn clear(&mut self) {
        self.entries.clear();
    }
}

impl Entries {
    pub(in crate::payload::compress::dynamic::table) const fn front(&self) -> Row {
        self.front
    }

    pub(in crate::payload::compress::dynamic) const fn len(&self) -> usize {
        self.len as usize
    }

    pub(in crate::payload::compress::dynamic) const fn size(&self) -> u32 {
        self.size
    }

    pub(in crate::payload::compress::dynamic) const fn limit(&self) -> usize {
        self.limit as usize
    }

    pub(in crate::payload::compress::dynamic) const fn tail(&self) -> table::raw::Cursor {
        self.tail
    }

    pub(in crate::payload::compress::dynamic) const fn is_single(&self) -> bool {
        self.len == 1
    }

    pub(in crate::payload::compress::dynamic) fn set_limit(
        &mut self,
        limit: usize,
        capacity: usize,
    ) {
        self.limit = limit.min(capacity) as u32;
    }

    pub(in crate::payload::compress::dynamic) fn clear(&mut self) {
        self.len = 0;
        self.tail = table::raw::Cursor::ZERO;
        self.size = 0;
    }
}

impl Size {
    pub(in crate::payload::compress::dynamic) const fn from_data(len: u32) -> Self {
        Self(len)
    }

    pub(in crate::payload::compress::dynamic) const fn from_total(total: u32) -> Self {
        Self(total - ENTRY_OVERHEAD as u32)
    }

    pub(in crate::payload::compress::dynamic) const fn into_u32(self) -> u32 {
        self.0
    }

    pub(in crate::payload::compress::dynamic) const fn data_len(self) -> usize {
        self.into_u32() as usize
    }

    pub(in crate::payload::compress::dynamic) const fn get(self) -> usize {
        self.data_len() + ENTRY_OVERHEAD
    }
}

const _: () = {
    assert!(core::mem::size_of::<Size>() == core::mem::size_of::<u32>());
    assert!(core::mem::size_of::<Option<Row>>() == core::mem::size_of::<u32>());
    assert!(core::mem::size_of::<Place>() == core::mem::size_of::<u32>());
    assert!(core::mem::size_of::<<mode::Staged as mode::Private>::Hash>() == 0);
};
