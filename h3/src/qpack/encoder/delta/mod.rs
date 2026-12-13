mod journal;

use delta::buffer::Storage;
pub(crate) use journal::Journal;
use o3::depot::map::ledger::Position;
use sark_core::http::{
    field::metadata::{integer, map::record::Entry, strings},
    payload::compress::dynamic::{self, mode, table},
};
use table::delta;

use crate::qpack::{self, dynamics, encoder, ledger};

pub(crate) struct Delta<'a> {
    base: u64,
    next: u64,
    count: &'a mut u64,
    count_range: u64,
    floor: u64,
    wire_len: usize,
    inner: delta::Draft<'a>,
}

impl<'a> Delta<'a> {
    pub(super) fn try_new(
        table: &'a mut dynamics::Table<mode::Direct>,
        floor: u64,
        buffer: &'a mut Option<Storage>,
    ) -> Result<Self, encoder::Error> {
        let bytes = table.view().capacity();
        let entries = bytes / dynamic::ENTRY_OVERHEAD;
        let staged = match buffer.take() {
            Some(staged) if staged.limits() == (bytes, entries) => staged,
            _ => Storage::try_new(bytes, entries)?,
        };
        let buffer = buffer.insert(staged);
        let base = table.view().insert_count();
        let (entries, count, maximum) = table.parts();
        Ok(Self {
            base,
            next: base,
            count,
            count_range: (maximum / 32) * 2,
            floor,
            wire_len: 0,
            inner: delta::Draft::new(entries, buffer),
        })
    }

    pub(super) const fn base(&self) -> u64 {
        self.base
    }

    pub(super) fn name(
        &mut self,
        name: &[u8],
        permit: &mut ledger::Ledger<'_>,
        output: &mut encoder::Output,
    ) -> Option<Result<(), encoder::Error>> {
        let mut search = permit.search(self.base, self.next, &mut self.floor)?;
        let needle = self.inner.needle(name);
        if search.has_staged()
            && let Some(relative) = self.inner.staged(needle, 0)
            && let Some(index) = search.publish::<true>(relative)
        {
            return Some(output.dynamic_name(index));
        }
        let relative = self.inner.base(needle, search.first()?)?;
        Some(output.dynamic_name(search.publish::<false>(relative)?))
    }

    pub(super) fn encode(
        &mut self,
        field: Entry<'_>,
        permit: &mut ledger::Ledger<'_>,
        output: &mut encoder::Output,
        encoding: strings::Encoding,
    ) -> Result<(), encoder::Error> {
        let mut query = self.inner.query(field);
        if let Some(mut search) = permit.search(self.base, self.next, &mut self.floor) {
            let staged = search.has_staged();
            let base = search.first();
            if staged
                && let Some(relative) = query.staged_exact(0)
                && let Some(index) = search.publish::<true>(relative)
            {
                return output.use_dynamic(index);
            }
            if let Some(first) = base
                && let Some(relative) = query.base_exact(first)
                && let Some(index) = search.publish::<false>(relative)
            {
                return output.use_dynamic(index);
            }
            if staged
                && let Some(relative) = query.staged_name(0)
                && let Some(index) = search.publish::<true>(relative)
            {
                return output.copy_dynamic(index, query.field().value, encoding);
            }
            if let Some(first) = base
                && let Some(relative) = query.base_name(first)
                && let Some(index) = search.publish::<false>(relative)
            {
                return output.copy_dynamic(index, query.field().value, encoding);
            }
        }
        output.literal(field, encoding)?;
        let Some(index) = qpack::Reference::new(self.next) else {
            return Ok(());
        };
        let field = query.field();
        let name = integer::PrefixedInt::<5>::new(field.name.len() as u64);
        let value = integer::PrefixedInt::<7>::new(field.value.len() as u64);
        let prefixes = name.encoded_len().get() + value.encoded_len().get();
        let Some(bytes) = (field.name.len() + field.value.len()).checked_add(prefixes) else {
            return Ok(());
        };
        let Some(wire) = self.wire_len.checked_add(bytes) else {
            return Ok(());
        };
        let oldest = if self.floor < self.base {
            let distance = self.base - self.floor - 1;
            Position::Base(match usize::try_from(distance) {
                Ok(relative) => relative,
                Err(_) => usize::MAX,
            })
        } else {
            Position::Staged(0)
        };
        if query.try_admit(oldest).is_ok() {
            self.next = index.required().get();
            self.wire_len = wire;
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Journal<'a> {
        Journal::new(self.count, self.next, self.wire_len, self.inner.finish())
    }

    pub(super) fn rollback(self) {
        self.inner.rollback();
    }

    pub(super) const fn encode_count(&self, required: u64) -> u64 {
        if required == 0 || self.count_range == 0 {
            return 0;
        }
        required % self.count_range + 1
    }
}

const _: () = assert!(usize::BITS <= u64::BITS);
