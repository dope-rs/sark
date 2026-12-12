use crate::payload::compress::dynamic::table::{slot, state::Row};

const LATER: u32 = 1 << 31;

#[derive(Clone, Copy)]
#[repr(C)]
pub struct Chain {
    tags: [u32; 2],
    older: [u32; 2],
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct Direct {
    pub(super) slot: slot::Slot,
    pub(in crate::payload::compress::dynamic) chain: Chain,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Staged(pub(super) slot::Slot);

impl Chain {
    pub(in crate::payload::compress::dynamic) const fn new(
        tags: [u32; 2],
        older: [Option<Row>; 2],
    ) -> Self {
        let [name, exact] = older;
        Self {
            tags,
            older: [code(name), code(exact)],
        }
    }

    pub(in crate::payload::compress::dynamic) const fn bare(
        exact: u32,
        older: Option<Row>,
    ) -> Self {
        Self {
            tags: [0, exact],
            older: [LATER, code(older)],
        }
    }

    pub(crate) const fn tags(&self) -> [u32; 2] {
        self.tags
    }

    pub(in crate::payload::compress::dynamic) const fn older<const N: usize>(
        &self,
    ) -> Option<Row> {
        Row::link(self.older[N - 1] & !LATER)
    }

    pub(crate) const fn is_tip<const N: usize>(&self) -> bool {
        self.older[N - 1] & LATER == 0
    }

    pub(crate) const fn retire<const N: usize>(&mut self) {
        self.older[N - 1] |= LATER;
    }
}

impl Direct {
    pub(in crate::payload::compress::dynamic) const fn new(slot: slot::Slot, chain: Chain) -> Self {
        Self { slot, chain }
    }
}

const fn code(row: Option<Row>) -> u32 {
    match row {
        Some(row) => row.code(),
        None => 0,
    }
}

impl Staged {
    pub(crate) const fn new(slot: slot::Slot) -> Self {
        Self(slot)
    }
}

const _: () = {
    assert!(core::mem::size_of::<Chain>() == 2 * core::mem::size_of::<u64>());
    assert!(core::mem::size_of::<Direct>() == 3 * core::mem::size_of::<u64>());
    assert!(core::mem::size_of::<Staged>() == slot::Slot::BYTES);
};
