use o3::depot::map::{
    self,
    keyed::{self, Cell, Key, Probe},
};

use crate::{
    field::metadata::map::record::Span,
    payload::compress::dynamic::{
        mode::{self, records::Chain},
        table::{
            self,
            state::{Place, Row},
        },
    },
};

#[derive(Clone, Copy)]
pub(in crate::payload::compress::dynamic) struct Tip {
    tag: u32,
    row: Row,
}

#[derive(Clone, Copy)]
pub(in crate::payload::compress::dynamic) struct Find<'field, S, const N: usize> {
    source: S,
    field: [&'field [u8]; N],
    tag: u32,
}

#[derive(Clone, Copy)]
pub(in crate::payload::compress::dynamic) struct Exactly {
    tag: u32,
    place: Place,
}

pub(in crate::payload::compress::dynamic) trait Source<'a>: Copy {
    unsafe fn spans<const N: usize>(self, row: Row) -> [Span<'a>; N];
}

impl Tip {
    pub(in crate::payload::compress::dynamic) unsafe fn halves(
        index: &mut [Option<Self>],
    ) -> [keyed::Cells<&mut [Option<Self>]>; 2] {
        let (names, exacts) = index.split_at_mut(index.len() / 2);
        unsafe {
            [
                keyed::raw::Adopt::adopt(names),
                keyed::raw::Adopt::adopt(exacts),
            ]
        }
    }

    pub(in crate::payload::compress::dynamic) unsafe fn half<const N: usize>(
        index: &[Option<Self>],
    ) -> keyed::Cells<&[Option<Self>]> {
        let (names, exacts) = index.split_at(index.len() / 2);
        unsafe { keyed::raw::Adopt::adopt(if N == 1 { names } else { exacts }) }
    }

    pub(in crate::payload::compress::dynamic) unsafe fn unlist(
        index: &mut [Option<Self>],
        chain: Chain,
        place: Place,
    ) {
        let [name, exact] = chain.tags();
        unsafe {
            let [mut names, mut exacts] = Self::halves(index);
            if chain.is_tip::<1>() {
                keyed::raw::Locate::locate(&mut names, Exactly::new(name, place)).into_inner();
            }
            if chain.is_tip::<2>() {
                keyed::raw::Locate::locate(&mut exacts, Exactly::new(exact, place)).into_inner();
            }
        }
    }

    pub(in crate::payload::compress::dynamic) const fn row(&self) -> Row {
        self.row
    }

    const fn point(&mut self, row: Row) -> Row {
        let older = self.row;
        self.row = row;
        older
    }
}

impl<'field, S, const N: usize> Find<'field, S, N> {
    pub(in crate::payload::compress::dynamic) const fn new(
        source: S,
        field: [&'field [u8]; N],
        tag: u32,
    ) -> Self {
        Self { source, field, tag }
    }
}

impl<'a, S: Source<'a>, const N: usize> Find<'_, S, N> {
    pub(in crate::payload::compress::dynamic) fn stack(
        self,
        mut plane: keyed::Cells<&mut [Option<Tip>]>,
        row: Row,
    ) -> Option<Row> {
        match plane.entry(self) {
            map::Entry::Occupied(mut tip) => Some(tip.get_mut().point(row)),
            map::Entry::Vacant(free) => {
                free.insert(row);
                None
            }
        }
    }
}

impl Exactly {
    const fn new(tag: u32, place: Place) -> Self {
        Self { tag, place }
    }
}

impl Cell for Tip {
    fn home(&self) -> u64 {
        u64::from(self.tag)
    }
}

impl<'a> Source<'a> for table::raw::Parts<'a, mode::Direct> {
    unsafe fn spans<const N: usize>(self, row: Row) -> [Span<'a>; N] {
        unsafe { table::raw::Entry::read(self, row.place()) }.spans()
    }
}

impl<'a, S: Source<'a>, const N: usize> Probe<Tip> for Find<'_, S, N> {
    fn hash(self) -> u64 {
        u64::from(self.tag)
    }

    fn same(self, item: &Tip) -> Option<&Tip> {
        if item.tag != self.tag {
            return None;
        }
        unsafe { self.source.spans::<N>(item.row) }
            .into_iter()
            .zip(self.field)
            .all(|(span, field)| span.is_equal(field))
            .then_some(item)
    }
}

impl<'a, S: Source<'a>, const N: usize> Key<Tip> for Find<'_, S, N> {
    type Rest = Row;

    fn make(self, rest: Row) -> Tip {
        Tip {
            tag: self.tag,
            row: rest,
        }
    }
}

impl Probe<Tip> for Exactly {
    fn hash(self) -> u64 {
        u64::from(self.tag)
    }

    fn same(self, item: &Tip) -> Option<&Tip> {
        self.place.is_row(item.row).then_some(item)
    }
}

const _: () = assert!(size_of::<Option<Tip>>() == size_of::<u64>());
