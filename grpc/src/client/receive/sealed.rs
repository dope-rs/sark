use dope::core::driver::schedule::ready::wake::table;
use o3::{
    base::num::bounded,
    depot::{self, capacity, queue::links},
};

use crate::client::receive::Index;

pub(in crate::client) enum Progress<'wait, 'd, T> {
    Ready(T),
    Pending(depot::raw::Proof<(&'wait table::Table<'d>, links::Index), capacity::Physical>),
}

pub(super) fn slot<'wait, 'd>(
    waiters: &'wait table::Table<'d>,
    index: Index,
) -> depot::raw::Proof<(&'wait table::Table<'d>, links::Index), capacity::Physical> {
    // SAFETY: receive issues this proof only after observing or removing a live claim.
    // Shared lends its fixed table of U unary + C stream slots to that same session.
    // Unary indices are below U; stream indices are U plus an index below C.
    // The admitted count U + C is at most u32::MAX, excluding the link sentinel.
    unsafe {
        let index = bounded::raw::U32::<0, { u32::MAX - 1 }>::from_proven(index.index() as u32);
        depot::raw::Proof::new((waiters, index.into()))
    }
}
