use dope::core::driver::schedule::ready::wake::table;

use crate::client::receive::{Index, Response, UnaryResult, claims::Fault};

pub trait Sealed {}

impl Sealed for UnaryResult<'_> {}
impl Sealed for Response<'_> {}

pub(in crate::client) enum Progress<'wait, 'd, T> {
    Ready(T),
    Disconnected,
    Missing,
    Pending(table::Slot<'wait, 'd>),
}

pub(super) fn pending<'wait, 'd, T>(
    waiters: &'wait table::Table<'d>,
    index: Index,
    fault: &mut Fault,
) -> Result<Progress<'wait, 'd, T>, crate::Status> {
    match fault.take() {
        Some(error) => Err(error.take().0),
        None => Ok(Progress::Pending(waiters.try_slot(index.index())?)),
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
