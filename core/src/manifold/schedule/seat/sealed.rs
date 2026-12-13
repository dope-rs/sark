use o3::depot::{
    self,
    capacity::Physical,
    heap::keyed::{self, Table},
    map::Entry,
    queue::{
        indexed::lanes::{self, Position},
        links::Index,
    },
};

use crate::{
    deadline::{config::Config, control::Disabled},
    manifold::{
        self,
        schedule::{Slot, seat::exchange::Active},
    },
};

pub trait Sealed {}

impl Sealed for Config {}
impl Sealed for Disabled {}
impl Sealed for () {}
impl Sealed for Active<'_> {}

type Place<'a, P, R, X> = depot::raw::Proof<(&'a mut Table<Index, P, R, X>, Index), Physical>;

pub(super) fn vacant<P: Ord, R, X>(
    timers: &mut Table<Index, P, R, X>,
    index: Index,
) -> keyed::Row<'_, Index, P, R, X, ()> {
    Table::vacant(unsafe { depot::raw::Proof::vacant(timers, index) })
}

pub(super) fn physical<P: Ord, R, X>(
    timers: &mut Table<Index, P, R, X>,
    index: Index,
) -> Place<'_, P, R, X> {
    unsafe { depot::raw::Proof::physical(timers, index) }
}

pub(super) fn cancel<K: manifold::Key, V, const N: usize, P: Ord, R, X>(
    slot: &Slot<'_, K, V, N>,
    timers: &mut Table<Index, P, R, X>,
) {
    if let Entry::Occupied(timer) = Table::entry(physical(timers, slot.into())) {
        timer.remove();
    }
}

pub(super) fn adopt<K: manifold::Key, V, const N: usize, S>(
    slots: &mut lanes::Table<K, V, N, S>,
    index: Index,
) -> (Slot<'_, K, V, N>, Position<'_, S>) {
    Position::adopt(unsafe { depot::raw::Proof::initialized((slots, index)) })
}
