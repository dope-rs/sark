use dope::core::driver::schedule::ready::wake::table;

use crate::client::receive::Index;

pub(in crate::client) enum Progress<'wait, 'd, T> {
    Ready(T),
    Pending(table::raw::Slot<'wait, 'd>),
}

pub(super) fn slot<'wait, 'd>(
    waiters: &'wait table::Table<'d>,
    index: Index,
) -> table::raw::Slot<'wait, 'd> {
    // SAFETY: receive issues this proof only after observing or removing a live claim.
    // Shared lends its fixed table of U unary + C stream slots to that same session.
    // Unary indices are below U; stream indices are U plus an index below C.
    // The admitted count U + C is at most u32::MAX, excluding the link sentinel.
    unsafe { table::raw::Slot::new(waiters, index.index()) }
}
