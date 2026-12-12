use sark_http::{field::metadata::integer, payload::compress::dynamic::table::delta};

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

    pub(in crate::qpack::encoder) fn exact(
        &self,
        search: &mut ledger::Search<'_>,
    ) -> Option<qpack::Reference> {
        if search.allows_after(self.base)
            && let Ok(first) = usize::try_from(search.first(*self.next))
            && let Some(relative) = self.inner.staged_exact(first)
            && let Some(index) = search.publish(*self.next, relative as u64)
        {
            return Some(index);
        }
        let first = usize::try_from(search.first(self.base)).ok()?;
        let relative = self.inner.base_exact(first)?;
        search.publish(self.base, relative as u64)
    }

    pub(in crate::qpack::encoder) fn name(
        &self,
        search: &mut ledger::Search<'_>,
    ) -> Option<qpack::Reference> {
        if search.allows_after(self.base)
            && let Ok(first) = usize::try_from(search.first(*self.next))
            && let Some(relative) = self.inner.staged_name(first)
            && let Some(index) = search.publish(*self.next, relative as u64)
        {
            return Some(index);
        }
        let first = usize::try_from(search.first(self.base)).ok()?;
        let relative = self.inner.base_name(first)?;
        search.publish(self.base, relative as u64)
    }

    pub(in crate::qpack::encoder) fn protect(&mut self, index: qpack::Reference) {
        *self.floor = (*self.floor).min(index.absolute());
    }

    pub(in crate::qpack::encoder) fn try_insert(&mut self) -> Result<(), encoder::Error> {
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
            delta::Position::Base(match usize::try_from(distance) {
                Ok(relative) => relative,
                Err(_) => usize::MAX,
            })
        } else {
            let distance = *self.floor - self.base;
            delta::Position::Staged(match usize::try_from(distance) {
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
