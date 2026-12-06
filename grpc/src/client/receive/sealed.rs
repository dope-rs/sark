use dope::core::driver::schedule::ready::wake::table;

use crate::client::receive::{Index, claims::Fault};

pub(in crate::client) enum Progress<'wait, 'd, T> {
    Ready(T),
    Disconnected,
    Missing,
    Pending(table::raw::Slot<'wait, 'd>),
}

pub(super) fn pending<'wait, 'd, T>(
    waiters: &'wait table::Table<'d>,
    index: Index,
    fault: &mut Fault,
) -> Result<Progress<'wait, 'd, T>, crate::Status> {
    match fault.take() {
        Some(error) => Err(error.take().0),
        None => Ok(Progress::Pending(slot(waiters, index))),
    }
}

pub(super) fn shutdown<const LIVE: bool>(
    reason: crate::Reason,
    fault: &mut Fault,
) -> crate::Status {
    if LIVE && let Some(error) = fault.take() {
        return error.take().0;
    }
    crate::Status::new(crate::Code::Unavailable, reason)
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
