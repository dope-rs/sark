use std::ptr::NonNull;

use o3::depot::arena::pool::{self, shared};
use crate::conn::{Cause, Error};

use super::{Policy, Record, Stored};

pub(super) fn release_slot<E>(slot: NonNull<pool::raw::Entry<shared::Resident<E>>>) {
    // SAFETY: the report owns this unique reservation; its pool drops after all reports.
    drop(unsafe { pool::raw::Unique::from_raw(slot) });
}

pub(super) fn release<E>(record: Record<E>) {
    if let Record::Armed { slot, .. } = record {
        release_slot(slot);
    }
}

pub(super) fn commit<E>(
    slot: NonNull<pool::raw::Entry<shared::Resident<E>>>,
    value: E,
) -> Stored<E> {
    // SAFETY: this report consumes its sole initialized-pool reservation.
    let entry = unsafe { pool::raw::Unique::from_raw(slot) }.commit(value).into_raw();
    // SAFETY: Counted is the transparent view of this initialized entry's one live edge.
    unsafe { Stored::from_raw(entry.cast()) }
}

pub(super) unsafe fn scoped<'a, E: 'a>(value: Stored<E>) -> Cause<'a, E> {
    // SAFETY: the caller keeps the exact pool alive throughout 'a.
    Cause::new(unsafe { pool::raw::Shared::from_raw(value.into_raw().cast()) })
}

/// # Safety
/// The original Port owning every edge is borrowed throughout 'a.
pub(crate) unsafe fn scope_error<'a, E: 'a, F: Policy<E>>(
    error: Error<F::Stored>,
) -> Error<F::Detail<'a>> {
    match error {
        Error::Classified(kind) => Error::Classified(kind),
        Error::Park(error) => Error::Park(error),
        Error::Ready(error) => Error::Ready(error),
        Error::Retain(error) => Error::Retain(error),
        Error::Ingress(error) => Error::Ingress(error),
        Error::Egress(error) => Error::Egress(error),
        Error::Receive { errno } => Error::Receive { errno },
        Error::Wire { detail, receive } =>
            Error::Wire { detail: unsafe { F::scoped(detail) }, receive },
        Error::Transmit { error, receive, wire } => Error::Transmit {
            error,
            receive,
            wire: match wire {
                Some(detail) => Some(unsafe { F::scoped(detail) }),
                None => None,
            },
        },
    }
}
