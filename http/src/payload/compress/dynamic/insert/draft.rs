use core::{borrow::BorrowMut, marker::PhantomData, mem};

use o3::buffer::write::Sink;

use crate::{
    field::metadata::map::record::Span,
    payload::compress::dynamic::{insert, insert::write, table},
};

pub struct Draft<T, S, const STANDALONE: bool = true> {
    pub(super) table: T,
    scan: PhantomData<fn() -> S>,
}

impl<T, S, const STANDALONE: bool> Draft<T, S, STANDALONE> {
    pub(super) const fn new(table: T) -> Self {
        Self {
            table,
            scan: PhantomData,
        }
    }
}

impl<T: BorrowMut<table::Table>, S: write::Phase, const STANDALONE: bool> Draft<T, S, STANDALONE> {
    pub fn table(&self) -> &table::Table {
        self.table.borrow()
    }

    pub fn writer(&mut self) -> insert::Writer<'_, S> {
        insert::Writer::new(self.table.borrow_mut())
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<(), write::Error> {
        self.writer().write_slice(bytes)
    }
}

pub(super) fn span(table: &table::Table, len: u32) -> Result<Span<'_>, insert::Error> {
    let state = table.storage.state();
    let parts = table.storage.memory().parts();
    let start = state.entries.tail();
    match table::raw::Ring::new(parts.arena).span(start, len as usize) {
        Some(name) => Ok(name),
        None => Err(insert::Error::Span(insert::Span::new(
            start.into_u32(),
            len,
            state.layout.arena_len,
        ))),
    }
}

const _: () = assert!(mem::size_of::<Draft<&mut table::Table, ()>>() == mem::size_of::<usize>());
