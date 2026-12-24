use crate::{head, pack::rows};

/// what all rows of a block say together
#[derive(Clone, Copy, Debug, Default)]
pub(in crate::pack) struct Count {
    pub(super) sum: u64,
    pub(super) seen: u64,
    pub(super) late: u64,
    pub(super) rows: usize,
}

/// what a block says beside its rows: their sum, and what it asks for
#[derive(Clone, Copy, Debug, Default)]
pub struct Tally<'b> {
    pub(super) count: rows::Count,
    pub(super) asked: head::Asked<'b>,
}

impl Count {
    pub(super) const fn add(&mut self, mark: u64) {
        self.late |= self.seen & mark >> 1;
        self.seen |= mark;
        self.sum = self.sum.wrapping_add(mark);
        self.rows += 1;
    }

    pub(super) const fn has_sort(&self, sort: rows::Sort) -> bool {
        self.has_flag(rows::Entry::once(sort))
    }

    pub(super) const fn has_flag(&self, flag: u64) -> bool {
        self.seen & flag != 0
    }

    pub(super) const fn size(&self) -> usize {
        rows::Entry::sum(self.sum)
    }

    pub(super) const fn is_bad(&self) -> bool {
        let twice = (self.sum ^ self.seen) & rows::Entry::ONCE;
        twice | self.seen & rows::Entry::BAD | self.late & rows::Entry::LINE != 0
    }
}

impl Tally<'_> {
    pub const fn size(&self) -> usize {
        self.count.size()
    }
}
