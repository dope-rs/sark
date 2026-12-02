use table::delta::{Borrow, buffer};

use crate::payload::compress::dynamic::{mode, table};

/// Owns one stable table/journal pair for the entire transaction.
/// # Safety
/// Implementations must return the same pair, with no other access while owned.
pub unsafe trait Source {
    fn parts(&self) -> (&table::Table<mode::Direct>, &buffer::Storage);
    fn parts_mut(&mut self) -> (&mut table::Table<mode::Direct>, &mut buffer::Storage);
}

unsafe impl Source for Borrow<'_> {
    fn parts(&self) -> (&table::Table<mode::Direct>, &buffer::Storage) {
        (self.table, self.pending)
    }

    fn parts_mut(&mut self) -> (&mut table::Table<mode::Direct>, &mut buffer::Storage) {
        (self.table, self.pending)
    }
}

/// Applies the original admitted journal without moving its owner.
///
/// # Safety
/// The pair must be unchanged since its Draft finished. Apply that journal
/// exactly once; no table, limit, or journal mutation may intervene.
pub unsafe fn apply<T: Source>(owner: &mut T) {
    let (table, pending) = owner.parts_mut();
    for item in pending.iter() {
        table::Input {
            table,
            field: item.0,
            digest: item.1,
            size: item.2,
        }
        .insert();
    }
}
