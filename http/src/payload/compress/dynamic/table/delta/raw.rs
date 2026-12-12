use std::{mem::MaybeUninit, ptr, slice};

use o3::{alloc::tail, depot::map::keyed};

use crate::{
    field::metadata::{
        block,
        map::record::{Entry, Span},
    },
    payload::compress::dynamic::{
        ENTRY_OVERHEAD, Field, Whole, field, mode,
        mode::records::Chain,
        table::{
            self,
            delta::{
                self,
                buffer::{Header, Storage},
            },
            state::{Row, Size, sealed},
        },
    },
};

pub struct Commit<'table> {
    pub(super) table: &'table mut table::Table<mode::Direct>,
    pub(super) pending: &'table mut Storage,
}

const _: () = assert!(size_of::<Commit<'_>>() == 2 * size_of::<usize>());

impl<'table> Commit<'table> {
    /// # Safety
    /// Both owners must remain unchanged since finishing the same unapplied journal.
    pub unsafe fn resume(
        table: &'table mut table::Table<mode::Direct>,
        pending: &'table mut Storage,
    ) -> Self {
        Self { table, pending }
    }

    pub fn fields(&self) -> impl DoubleEndedIterator<Item = Field<'_>> {
        let lines = Lines::new(self.pending);
        lines.records.iter().map(move |record| lines.field(record))
    }

    pub fn apply(self) {
        let Self { table, pending } = self;
        if pending.len() == 0 {
            return;
        }
        let change = pending.header().change;
        // SAFETY: the finished journal retains admission against this original table.
        unsafe { sealed::apply(&mut table.storage, change.base, entries(pending)) };
    }

    pub fn rollback(self) {
        self.pending.clear();
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
pub(super) struct Record {
    chain: Chain,
    start: u32,
    name_end: u32,
    end: u32,
    validation: Whole,
    named: bool,
}

#[derive(Clone, Copy)]
pub(in crate::payload::compress::dynamic) struct Lines<'a> {
    records: &'a [Record],
    data: &'a [u8],
}

struct Planes<'a> {
    head: &'a mut Header,
    records: &'a mut [MaybeUninit<Record>],
    index: &'a mut [MaybeUninit<Option<table::raw::Tip>>],
    data: &'a mut [MaybeUninit<u8>],
}

const _: () = assert!(size_of::<Record>() == ENTRY_OVERHEAD);

const fn cells(head: &Header) -> (usize, usize) {
    (
        head.entries as usize * size_of::<Record>(),
        head.cells as usize,
    )
}

impl<'a> Lines<'a> {
    fn new(storage: &'a Storage) -> Self {
        let view = tail::raw::View::new(&storage.block);
        let head = view.header();
        let tail = view.as_slice();
        unsafe {
            Self {
                records: slice::from_raw_parts(tail.as_ptr().cast(), head.len as usize),
                data: tail
                    .get_unchecked(head.data..head.data + head.used as usize)
                    .assume_init_ref(),
            }
        }
    }

    fn field(self, record: &Record) -> Field<'a> {
        let [name, value] = self.slices(record).map(Span::from_slice);
        Field {
            name,
            value,
            proof: record.validation.name(),
            validation: record.validation,
        }
    }

    fn slices<const N: usize>(self, record: &Record) -> [&'a [u8]; N] {
        unsafe {
            let name = self
                .data
                .get_unchecked(record.start as usize..record.name_end as usize);
            let mut fields = [name; N];
            if let Some(value) = fields.get_mut(1) {
                *value = self
                    .data
                    .get_unchecked(record.name_end as usize..record.end as usize);
            }
            fields
        }
    }
}

impl<'a> table::raw::Source<'a> for Lines<'a> {
    unsafe fn spans<const N: usize>(self, row: Row) -> [Span<'a>; N] {
        let record = unsafe { self.records.get_unchecked(row.place().index()) };
        self.slices(record).map(Span::from_slice)
    }
}

impl<'a> Planes<'a> {
    fn new(storage: &'a mut Storage) -> Self {
        let (head, tail) = storage.block.parts_mut();
        let (index, count) = cells(head);
        unsafe {
            let (records, rest) = tail.split_at_mut_unchecked(index);
            let (planes, data) = rest.split_at_mut_unchecked(head.data - index);
            Self {
                records: slice::from_raw_parts_mut(
                    records.as_mut_ptr().cast(),
                    head.entries as usize,
                ),
                index: slice::from_raw_parts_mut(planes.as_mut_ptr().cast(), count),
                data,
                head,
            }
        }
    }
}

fn plane<const N: usize>(storage: &Storage) -> keyed::Cells<&[Option<table::raw::Tip>]> {
    let view = tail::raw::View::new(&storage.block);
    let head = view.header();
    let (index, count) = cells(head);
    unsafe {
        table::raw::Tip::half::<N>(slice::from_raw_parts(
            view.as_slice().as_ptr().add(index).cast(),
            count,
        ))
    }
}

pub(super) fn initialize(storage: &mut Storage) {
    for cell in Planes::new(storage).index {
        cell.write(None);
    }
}

pub(super) fn clear(storage: &mut Storage) {
    let Planes {
        head,
        records,
        index,
        ..
    } = Planes::new(storage);
    unsafe {
        let index = index.assume_init_mut();
        let live = records.get_unchecked(..head.len as usize).assume_init_ref();
        for (ordinal, record) in (0..).zip(live) {
            table::raw::Tip::unlist(index, record.chain, Row::nth(ordinal).place());
        }
    }
    head.len = 0;
    head.used = 0;
}

pub(super) fn newest<const N: usize>(
    storage: &Storage,
    field: [&[u8]; N],
    tag: u32,
    first: usize,
    oldest: usize,
) -> Option<usize> {
    let lines = Lines::new(storage);
    let len = lines.records.len();
    let retained = len.saturating_sub(oldest);
    if first >= retained {
        return None;
    }
    let plane = plane::<N>(storage);
    let mut row = plane.get(table::raw::Find::new(lines, field, tag))?.row();
    let mut relative = len - row.code() as usize;
    while relative < first {
        let record = unsafe { lines.records.get_unchecked(row.place().index()) };
        row = record.chain.older::<N>()?;
        relative = len - row.code() as usize;
    }
    (relative < retained).then_some(relative)
}

pub(super) fn get(storage: &Storage, ordinal: usize) -> Option<Field<'_>> {
    let lines = Lines::new(storage);
    Some(lines.field(lines.records.get(ordinal)?))
}

pub(super) fn evict_one(
    change: &mut delta::Change,
    table: &table::Table<mode::Direct>,
    pending: &Storage,
) -> delta::Position {
    let count = table.entry_count();
    let base = change.base as usize;
    if base < count {
        let index = count - base - 1;
        // SAFETY: the base still retains its oldest live row at this relative index.
        let entry = unsafe { table.storage.memory().read(index as u32) };
        change.base += 1;
        change.size -= entry.size().get();
        return delta::Position::Base(index);
    }
    let index = change.staged as usize;
    // SAFETY: positive prospective size with no base rows proves a live staged row remains.
    let record = unsafe { Lines::new(pending).records.get_unchecked(index) };
    change.staged += 1;
    change.size -= Size::from_data(record.end - record.start).get();
    delta::Position::Staged(index)
}

fn entries(storage: &Storage) -> impl Iterator<Item = sealed::Fresh<'_>> {
    let first = storage.header().change.staged as usize;
    let lines = Lines::new(storage);
    // SAFETY: finishing retains the admitted change for this exact journal.
    let live = unsafe { lines.records.get_unchecked(first..) };
    live.iter().map(move |record| {
        let [name, value] = lines.slices(record);
        let [tag, exact] = record.chain.tags();
        sealed::Fresh {
            field: Entry::new(name, value),
            check: record.validation,
            name: record.named.then_some(tag),
            exact,
            size: Size::from_data(record.end - record.start),
        }
    })
}

pub(super) fn append<const NAME: bool>(
    storage: &mut Storage,
    entry: delta::Insertion<'_>,
) -> Result<(), delta::Failure> {
    let field = entry.probe.field();
    let name = field.name.len();
    let head = storage.header();
    let limit = field::NAME_LEN_MASK as usize;
    if name > limit {
        return Err(delta::Failure::Name {
            actual: name,
            limit,
        });
    }
    let ordinal = head.len;
    if ordinal >= head.entries {
        return Err(delta::Failure::Entries {
            len: ordinal as usize,
            limit: head.entries as usize,
        });
    }
    let start = head.used;
    let end =
        (start as usize)
            .checked_add(entry.size.data_len())
            .ok_or(delta::Failure::Length {
                name,
                value: field.value.len(),
            })?;
    if end > head.bytes as usize {
        return Err(delta::Failure::Bytes {
            required: end,
            limit: head.bytes as usize,
        });
    }
    let mut value = block::Value::new();
    value.extend(field.value);
    let check = Whole::from_value(block::Name::classify(field.name), value);
    let [tag, exact] = entry.probe.digest().tags();
    let row = Row::nth(ordinal);
    let Planes {
        head,
        records,
        index,
        data,
    } = Planes::new(storage);
    let (lines, [names, exacts]) = unsafe {
        (
            Lines {
                records: records.get_unchecked(..ordinal as usize).assume_init_ref(),
                data: data.get_unchecked(..start as usize).assume_init_ref(),
            },
            table::raw::Tip::halves(index.assume_init_mut()),
        )
    };
    let older = table::raw::Find::new(lines, [field.name, field.value], exact).stack(exacts, row);
    let prior = if NAME {
        table::raw::Find::new(lines, [field.name], tag).stack(names, row)
    } else {
        None
    };
    let chain = if NAME {
        Chain::new([tag, exact], [prior, older])
    } else {
        Chain::bare(exact, older)
    };
    // SAFETY: the admitted ordinal and both source lengths fit the disjoint record
    // and data planes of this exclusive journal. Neither source borrows the journal.
    unsafe {
        if let Some(prior) = prior {
            records
                .get_unchecked_mut(prior.place().index())
                .assume_init_mut()
                .chain
                .retire::<1>();
        }
        if let Some(prior) = older {
            records
                .get_unchecked_mut(prior.place().index())
                .assume_init_mut()
                .chain
                .retire::<2>();
        }
        records.get_unchecked_mut(ordinal as usize).write(Record {
            chain,
            start,
            name_end: start + name as u32,
            end: end as u32,
            validation: check,
            named: NAME,
        });
        let out = data.as_mut_ptr().cast::<u8>().add(start as usize);
        ptr::copy_nonoverlapping(field.name.as_ptr(), out, name);
        ptr::copy_nonoverlapping(field.value.as_ptr(), out.add(name), field.value.len());
    }
    head.len = ordinal + 1;
    head.used = end as u32;
    Ok(())
}
