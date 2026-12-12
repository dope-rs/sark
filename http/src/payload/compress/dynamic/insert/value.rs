use core::{borrow::BorrowMut, ops};

use insert::{Draft, draft, stages::Ready};
use table::{slot::Slot, state};

use crate::{
    field::metadata::{
        block::{self, buffer::Prefix},
        map::record::Span,
    },
    payload::compress::dynamic::{Whole, insert, table},
};

/// Exclusive value-writing phase of one dynamic-table insertion.
pub struct Value<T = table::Table>(Draft<T, block::Value>);

impl<T> Value<T> {
    pub(in crate::payload::compress::dynamic) const fn new(table: T) -> Self {
        Self(Draft::new(table))
    }
}

impl<T: BorrowMut<table::Table>> Value<T> {
    pub fn truncate(&mut self, len: usize) -> Result<(), insert::Error> {
        let parts = self.0.table.borrow_mut().storage.parts_mut();
        let state = parts.state;
        let start = state.insert.name_len();
        let end = state.insert.len.get();
        if len < start as usize {
            return Err(insert::Error::Range(insert::Range::new(len, start, end)));
        }
        let Some(next) = state.insert.len.shrink(len) else {
            return Err(insert::Error::Range(insert::Range::new(len, start, end)));
        };
        if len < end as usize {
            let ring = table::raw::Ring::new(parts.arena);
            let cursor = state
                .entries
                .tail()
                .advance(start as usize, parts.arena.len());
            let value = ring.stored(cursor, len - start as usize);
            state.insert.value = block::Value::from_span(value);
            state.insert.len = next;
            state.insert.tail = state.entries.tail().advance(len, parts.arena.len());
        }
        Ok(())
    }

    pub fn proof(&self) -> block::Name {
        self.table().storage.state().insert.proof()
    }

    pub fn validation(&self) -> block::Validation {
        self.table().storage.state().insert.value.finish()
    }

    pub fn max_size(&self) -> usize {
        self.table().max_size()
    }

    pub fn name(&self) -> Result<Span<'_>, insert::Error> {
        let table = self.table();
        draft::span(table, table.storage.state().insert.name_len())
    }

    pub fn named(&self) -> Result<block::Named<'_>, insert::Error> {
        Ok(block::Named::from_scanned(self.name()?, self.proof()))
    }

    pub fn value(&self) -> Result<Span<'_>, insert::Error> {
        project(self.table())
    }

    pub fn valued(&self) -> Result<block::Valued<'_>, insert::Error> {
        Ok(block::Valued::from_scanned(
            self.value()?,
            self.validation(),
        ))
    }

    pub fn value_prefix(&self) -> Result<Prefix<'_, block::Value>, insert::Error> {
        Ok(Prefix::from_scanned(
            self.value()?,
            self.table().storage.state().insert.value,
        ))
    }

    pub fn commit(mut self) -> T {
        let table = self.0.table.borrow_mut();
        let current = table.storage.state();
        let size = state::Size::from_data(current.insert.len.get());
        let slot = Slot::pack(
            current.entries.tail(),
            current.insert.name_len() as usize,
            Whole::from_value(current.insert.proof(), current.insert.value),
        );
        let tail = current.insert.tail;
        table.edit().publish(slot, size, tail);
        self.0.table
    }
}

impl Value {
    pub fn discard(self) -> Ready {
        Ready::new(self.0.table)
    }
}

fn project(table: &table::Table) -> Result<Span<'_>, insert::Error> {
    let parts = table.storage.memory().parts();
    let state = parts.state;
    let name_len = state.insert.name_len();
    let total = state.insert.len.get();
    if total < name_len {
        return Err(insert::Error::Range(insert::Range::new(
            total as usize,
            name_len,
            total,
        )));
    }
    let ring = table::raw::Ring::new(parts.arena);
    let start = state
        .entries
        .tail()
        .advance(name_len as usize, parts.arena.len());
    let len = total - name_len;
    match ring.span(start, len as usize) {
        Some(value) => Ok(value),
        None => Err(insert::Error::Span(insert::Span::new(
            start.into_u32(),
            len,
            state.layout.arena_len,
        ))),
    }
}

impl<T> ops::Deref for Value<T> {
    type Target = Draft<T, block::Value>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> ops::DerefMut for Value<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}
