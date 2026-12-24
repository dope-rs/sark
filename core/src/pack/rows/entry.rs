use crate::pack::rows;

/// a line of a head: where it lies, what it is, and what it says as a number
#[derive(Clone, Copy, Debug)]
pub struct Entry {
    pub(crate) mark: u64,
    pub(crate) field: rows::Field,
    pub(crate) fact: u64,
}

const SIZE: u32 = 22;
const FLAGS: u32 = 50;
const KIND: u32 = 60;

const _: () = {
    let last = Entry::once(rows::Sort::Status);
    let count = (Entry::ONCE / last) as usize;
    assert!(
        last == 1 << 8 && count * Entry::LEAST > Entry::MOST,
        "so many fields of one kind that they leave their lane are more than a head may say"
    );
    assert!(
        Entry::DEAD + Entry::MOST <= rows::Place::OWN,
        "all letters of a head find a place behind those of a table"
    );
    let most = Entry::MOST * (Entry::TABLE + Entry::LEAST + 2);
    assert!(
        most as u64 >> (FLAGS - SIZE) == 0,
        "one field for each byte of a block, all of them the longest, stays in its lane"
    );
    assert!(Entry::SILENT << 1 == 1 << KIND && rows::Sort::Bad as u8 as u64 >> (64 - KIND) == 0);
};

impl Entry {
    /// so much a table of HPACK holds, and no row that one byte names weighs more
    pub const TABLE: usize = 4096;
    /// the letters of a table, with those of rows that are gone
    pub const DEAD: usize = 2 * Self::TABLE;
    /// a head that says more is read by nobody, and no block of a head is longer in its code
    pub const MOST: usize = {
        use crate::head::LIMIT;
        3 * LIMIT
    };
    pub(super) const LEAST: usize = 32;
    pub(crate) const BLANK: Self = Self {
        mark: 0,
        field: rows::Field {
            name: rows::Place::new(0, 0),
            value: rows::Place::new(0, 0),
        },
        fact: 0,
    };

    pub(super) const ONCE: u64 = (1 << SIZE) - 1;
    pub(super) const LINE: u64 = 1 << FLAGS;
    pub(super) const FRONT: u64 = Self::LINE << 1;
    pub(super) const CODING: u64 = 1 << 52;
    pub(super) const AGAIN: u64 = Self::CODING << 1;
    pub(super) const EXPECT: u64 = 1 << 54;
    pub(super) const WANTS: u64 = 1 << 55;
    pub(crate) const BAD: u64 = 1 << 56;
    pub(super) const ALIEN: u64 = 1 << 57;
    pub(super) const ODD: u64 = 1 << 58;
    pub(super) const SILENT: u64 = 1 << 59;

    pub(super) const fn once(sort: rows::Sort) -> u64 {
        1 << sort as u8 & 0x1ff
    }

    pub(super) const fn sum(marks: u64) -> usize {
        (marks << (64 - FLAGS) >> (64 - FLAGS + SIZE)) as usize
    }

    pub(super) const fn mark(sort: rows::Sort, flags: u64) -> u64 {
        Self::once(sort) | flags | (sort as u64) << KIND
    }

    pub(super) const fn new(field: rows::Field, fact: rows::Fact) -> Self {
        let size = Self::LEAST + field.name.size() + field.value.size();
        Self {
            mark: fact.mark | Self::lane(size),
            field,
            fact: fact.value,
        }
    }

    pub(crate) const fn path(text: &str) -> u64 {
        rows::Sort::Path.mark() | Self::lane(Self::LEAST + b":path".len() + text.len())
    }

    pub(super) const fn lane(size: usize) -> u64 {
        (size as u64) << SIZE
    }

    pub(crate) const fn room(code: &[u8]) -> u64 {
        Self::lane(2 * code.len())
    }

    pub(super) const fn kind(&self) -> usize {
        (self.mark >> KIND) as usize
    }

    pub const fn size(&self) -> usize {
        Self::sum(self.mark)
    }

    pub const fn label(&self) -> rows::Label {
        rows::Label {
            sort: rows::Sort::ALL[self.kind()],
            name: self.field.name,
        }
    }
}
