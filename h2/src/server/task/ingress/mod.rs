use std::ptr::NonNull;

use o3::depot::{
    self, index::Initialized, map::direct, queue::{indexed::keyed, links},
};
use sark_core::decode::incoming::Incoming;

pub enum Admission {}
pub enum Build {}
use Build as Building;

use crate::stream::Key;

pub type AdmissionLink = keyed::Link<Key, Admission>;
pub type BuildLink = keyed::Link<Key, Building>;

// Published FIFO membership ties each projection to its original table plane.
pub unsafe trait Inputs: Incoming {
    fn admission_mut(&mut self) -> Option<&mut AdmissionLink>;
    fn build_mut(&mut self) -> Option<&mut BuildLink>;
    fn admission(input: depot::raw::Proof<&Self, Initialized<Admission>>) -> &AdmissionLink;
    fn build(input: depot::raw::Proof<&Self, Initialized<Build>>) -> &BuildLink;
}

unsafe impl Inputs for std::convert::Infallible {
    fn admission_mut(&mut self) -> Option<&mut AdmissionLink> { match *self {} }
    fn build_mut(&mut self) -> Option<&mut BuildLink> { match *self {} }
    fn admission(input: depot::raw::Proof<&Self, Initialized<Admission>>) -> &AdmissionLink {
        match *input.into_inner() {}
    }
    fn build(input: depot::raw::Proof<&Self, Initialized<Build>>) -> &BuildLink {
        match *input.into_inner() {}
    }
}
pub type Occupied<'a, I, Q = ()> = direct::Occupied<'a, Key, I, Q>;
pub type Vacancy<'a, I, Q = ()> = direct::Vacant<'a, Key, I, Q>;

mod data;
pub(super) mod errors;

pub(super) use data::{Data, discard, discard_bound};

pub(super) struct Queue<'a, I, Q> {
    entries: &'a direct::Table<Key, I>,
    selected: (Key, &'a keyed::Link<Key, Q>),
    queue: &'a mut keyed::Fifo<Key, Q>,
}

impl<'a, I, Q> Queue<'a, I, Q> {
    pub(in crate::server::task) fn new(
        entries: &'a direct::Table<Key, I>,
        key: Key,
        link: &'a keyed::Link<Key, Q>,
        queue: &'a mut keyed::Fifo<Key, Q>,
    ) -> Self {
        Self { entries, selected: (key, link), queue }
    }
}

fn admission<'a, I: Inputs>(
    live: depot::raw::Proof<
        (&'a direct::Table<Key, I>, links::Index), Initialized<Admission>,
    >,
) -> &'a AdmissionLink {
    let (input, _) = direct::Table::project(live);
    // The admission FIFO proves this initialized plane in its original table.
    I::admission(unsafe { depot::raw::Proof::new(input.as_ref()) })
}

fn building<'a, I: Inputs>(
    live: depot::raw::Proof<
        (&'a direct::Table<Key, I>, links::Index), Initialized<Building>,
    >,
) -> &'a BuildLink {
    let (input, _) = direct::Table::project(live);
    // The build FIFO proves this initialized plane in its original table.
    I::build(unsafe { depot::raw::Proof::new(input.as_ref()) })
}

// Each owner keeps the selected link and all neighbors in the original plane.
unsafe impl<I: Inputs>
    depot::raw::KeyOwner<Admission> for Queue<'_, I, Admission>
{
    type Key = Key;
    type Fifo = keyed::Fifo<Key, Admission>;

    fn parts(&self) -> (Key, &AdmissionLink) { self.selected }
    fn fifo(&self) -> &Self::Fifo { self.queue }

    fn link(
        live: depot::raw::Proof<(&Self, links::Index), Initialized<Admission>>,
    ) -> &AdmissionLink {
        admission(unsafe { live.map(|(owner, index)| (owner.entries, index)) })
    }
}

unsafe impl<I: Inputs>
    depot::raw::KeyOwner<Building> for Queue<'_, I, Building>
{
    type Key = Key;
    type Fifo = keyed::Fifo<Key, Building>;

    fn parts(&self) -> (Key, &BuildLink) { self.selected }
    fn fifo(&self) -> &Self::Fifo { self.queue }

    fn link(
        live: depot::raw::Proof<(&Self, links::Index), Initialized<Building>>,
    ) -> &BuildLink {
        building(unsafe { live.map(|(owner, index)| (owner.entries, index)) })
    }
}

pub struct Turn<'a, I, Q = ()> {
    pub(in crate::server::task) occupied: Occupied<'a, I, Q>,
    pub(in crate::server::task) link: NonNull<BuildLink>,
}

impl<'a, I: Inputs, Q> Turn<'a, I, Q> {
    pub fn key(&self) -> Key { self.occupied.key() }

    pub fn as_mut_ptr(&mut self) -> NonNull<I> { NonNull::from(self.occupied.get_mut()) }
}

