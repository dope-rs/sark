use std::{mem::ManuallyDrop, ptr};
use o3::buffer::resident;
use sark_core::{body::credit, decode::incoming::Incoming};
use sark_http::field::metadata::section::rules;
use crate::{
    conn::{event, machine},
    server::{payload, sync::{Dispatch, book::phase::{Entry, Phase}}},
};

type Connection<'d, R> = machine::Connection<
    'd, crate::ServerRole, <R as sark_core::decode::Decode<'d>>::Plan,
    resident::Shared<'d>, rules::RejectPush, event::Ignore,
>;

#[repr(C)]
struct InputLayout<T> { tag: u8, input: T }

/// # Safety
/// The selected Phase is Input, or its old payload has been consumed.
pub unsafe fn input_ptr<'d, R: Dispatch<'d>>(
    root: ptr::NonNull<Phase<'d, R>>,
) -> ptr::NonNull<R::Incoming> {
    unsafe { root.byte_add(std::mem::offset_of!(InputLayout<R::Incoming>, input)).cast() }
}

/// # Safety
/// The entry is removed only from the exact account's original table.
pub(super) unsafe fn close<'d, R: Dispatch<'d>>(
    entry: Entry<'_, 'd, R>,
    account: &mut credit::raw::Account,
    conn: &mut Connection<'d, R>,
) -> Result<(), payload::Error> {
    account.scope(|mut ledger| {
        let mut entry = ManuallyDrop::new(entry);
        // The original table is owned beside this account for its whole lifetime.
        let input = unsafe { ledger.bind_mut(&mut *entry).into_slot() };
        close_bound(input, &mut ledger, conn)
    })
}

pub(super) fn close_bound<'d, R: Dispatch<'d>, O: credit::Origin>(
    mut input: credit::Loan<o3::mem::slot::Occupied<'_, Entry<'_, 'd, R>>, O>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    conn: &mut Connection<'d, R>,
) -> Result<(), payload::Error> {
    let mut root = input.as_mut_ptr();
    let entry = unsafe { root.as_mut() };
    let stream = entry.key();
    let place = ptr::NonNull::from(entry.get_mut());
    match unsafe { &mut *place.as_ptr() } {
        Phase::Input(body) => {
            let body = ptr::NonNull::from(body);
            let vacant = unsafe { root.as_ptr().read() }.into_uninit();
            let body = unsafe { input.project(body) };
            let result = match R::Incoming::release(body) {
                Some(release) => payload::discard(release, ledger, credit::Disabled::new()),
                None => Ok(()),
            };
            drop(vacant);
            result
        }
        Phase::Head(head) => {
            let head = ptr::NonNull::from(head);
            let vacant = unsafe { root.as_ptr().read() }.into_uninit();
            conn.streams().headers().discard(stream);
            drop(unsafe { input.project(head) });
            drop(vacant);
            Ok(())
        }
        Phase::Status(_) | Phase::Body(_) => {
            let entry = unsafe { root.as_ptr().read() };
            drop(input.into_uninit());
            entry.discard();
            Ok(())
        }
    }
}
