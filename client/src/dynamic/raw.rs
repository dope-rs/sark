use std::{cell::UnsafeCell, mem::MaybeUninit, num::NonZero};

use dope::{core::driver::route::Identity, manifold::app::dispatch};
use o3::alloc::array;

use crate::dynamic::{Connector, Machine, channel, origin::Registered};

// SAFETY: this wrapper owns only its pinned Machine and forwards every lifecycle
// operation to it; the exact child retains its stopped and resumed cleanup proof.
unsafe impl<'s, 'd, ID: Identity> dispatch::raw::Resume<'d>
    for Connector<'s, 'd, ID>
where
    Machine<'s, 'd, ID, channel::Port<'d, ID>>: dispatch::raw::Resume<'d>,
{
}

pub(super) fn bucket<T>(owner: &array::Block<T, NonZero<usize>>, hash: u32) -> &T {
    let mask = owner.extent().get() - 1;
    // SAFETY: this initialized owner retains its nonzero extent, and
    // hash & mask <= mask < extent. The returned borrow retains that owner.
    unsafe { owner.get_unchecked(hash as usize & mask) }
}

/// # Safety
/// The end must be an admitted UTF-8 boundary inside this unchanged authority.
pub(super) unsafe fn prefix(value: &str, end: usize) -> &str {
    // SAFETY: the caller retains this authority's admitted host boundary.
    unsafe { value.get_unchecked(..end) }
}

pub(super) unsafe fn initialize<T>(entry: &UnsafeCell<MaybeUninit<T>>, value: T) -> &T {
    // SAFETY: the caller owns this distinct, uninitialized prefix end.
    unsafe { (*entry.get()).write(value) }
}

pub(super) unsafe fn registered<ID: Identity>(
    entries: &array::Block<UnsafeCell<MaybeUninit<Registered<ID>>>, NonZero<usize>>,
    index: usize,
) -> &Registered<ID> {
    // SAFETY: the original registry published this initialized index.
    unsafe { (&*entries.get_unchecked(index).get()).assume_init_ref() }
}

pub(super) unsafe fn drop_registered<ID: Identity>(
    entries: &mut array::Block<UnsafeCell<MaybeUninit<Registered<ID>>>, NonZero<usize>>,
    initialized: usize,
) {
    for index in 0..initialized {
        // SAFETY: each member of this exact initialized prefix is dropped once.
        unsafe { entries.get_unchecked_mut(index).get_mut().assume_init_drop() };
    }
}
