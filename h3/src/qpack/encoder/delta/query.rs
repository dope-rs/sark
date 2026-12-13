use o3::depot::map::ledger::Position;
use sark_http::{
    field::metadata::{integer, strings},
    payload::compress::dynamic::table::delta,
};

use crate::qpack::{self, encoder, ledger};

pub(in crate::qpack::encoder) struct Query<'a, 'table, 'field> {
    base: u64,
    next: &'a mut u64,
    floor: &'a mut u64,
    wire_len: &'a mut usize,
    inner: delta::Query<'a, 'field, 'table>,
}

impl<'a, 'table, 'field> Query<'a, 'table, 'field> {
    pub(super) const fn new(
        base: u64,
        next: &'a mut u64,
        floor: &'a mut u64,
        wire_len: &'a mut usize,
        inner: delta::Query<'a, 'field, 'table>,
    ) -> Self {
        Self {
            base,
            next,
            floor,
            wire_len,
            inner,
        }
    }

    pub(in crate::qpack::encoder) fn encode(
        &mut self,
        permit: &mut ledger::Ledger<'_>,
        output: &mut encoder::Output,
        encoding: strings::Encoding,
    ) -> Result<(), encoder::Error> {
        let next = *self.next;
        if let Some(mut search) = permit.search(next) {
            let (staged, base) = if search.allows_after(self.base) {
                (usize::try_from(search.first(next)).ok(), Some(0))
            } else {
                (None, usize::try_from(search.first(self.base)).ok())
            };
            if let Some(first) = staged
                && let Some(relative) = self.inner.staged_exact(first)
                && let Some(index) = search.publish(next, relative as u64)
            {
                self.protect(index);
                return output.use_dynamic(index, self.base);
            }
            if let Some(first) = base
                && let Some(relative) = self.inner.base_exact(first)
                && let Some(index) = search.publish(self.base, relative as u64)
            {
                self.protect(index);
                return output.use_dynamic(index, self.base);
            }
            if let Some(first) = staged
                && let Some(relative) = self.inner.staged_name(first)
                && let Some(index) = search.publish(next, relative as u64)
            {
                self.protect(index);
                return output.copy_dynamic(index, self.base, self.inner.field().value, encoding);
            }
            if let Some(first) = base
                && let Some(relative) = self.inner.base_name(first)
                && let Some(index) = search.publish(self.base, relative as u64)
            {
                self.protect(index);
                return output.copy_dynamic(index, self.base, self.inner.field().value, encoding);
            }
        }
        output.literal(self.inner.field(), encoding)?;
        self.try_insert()
    }

    fn protect(&mut self, index: qpack::Reference) {
        *self.floor = (*self.floor).min(index.absolute());
    }

    fn try_insert(&mut self) -> Result<(), encoder::Error> {
        let field = self.inner.field();
        let Some(index) = qpack::Reference::new(*self.next) else {
            return Ok(());
        };
        let name = field.name.len() as u64;
        let value = field.value.len() as u64;
        let Some(wire) = integer::PrefixedInt::<5>::new(name)
            .encoded_len()
            .get()
            .checked_add(field.name.len())
            .and_then(|len| {
                len.checked_add(integer::PrefixedInt::<7>::new(value).encoded_len().get())
            })
            .and_then(|len| len.checked_add(field.value.len()))
            .and_then(|len| self.wire_len.checked_add(len))
        else {
            return Ok(());
        };
        let position = if *self.floor < self.base {
            let distance = self.base - *self.floor - 1;
            Position::Base(match usize::try_from(distance) {
                Ok(relative) => relative,
                Err(_) => usize::MAX,
            })
        } else {
            let distance = *self.floor - self.base;
            Position::Staged(match usize::try_from(distance) {
                Ok(ordinal) => ordinal,
                Err(_) => usize::MAX,
            })
        };
        if self.inner.try_admit(position).is_ok() {
            *self.next = index.required().get();
            *self.wire_len = wire;
        }
        Ok(())
    }
}
