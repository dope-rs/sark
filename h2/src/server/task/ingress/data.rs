use std::ptr::NonNull;

use o3::depot::{self, map::direct, queue::indexed::keyed};
use sark_core::{
    body::{self, credit},
};

use crate::{server::payload, stream::Key};
use super::{Admission, Build as Building, Inputs, Occupied, Queue, Turn};

pub(in crate::server::task) struct Data<'a, I> {
    pub(in crate::server::task) entries: &'a mut direct::Table<Key, I>,
    pub(in crate::server::task) ready: &'a mut keyed::Fifo<Key, Building>,
    pub(in crate::server::task) admission: &'a mut keyed::Fifo<Key, Admission>,
    pub(in crate::server::task) credit: &'a mut credit::raw::Account,
}

impl<'a, I: Inputs> Data<'a, I> {
    pub(in crate::server::task) fn take_route(
        self,
    ) -> Option<(
        Occupied<'a, I, Admission>,
        &'a mut keyed::Fifo<Key, Admission>,
        &'a mut keyed::Fifo<Key, Building>,
        &'a mut credit::raw::Account,
    )> {
        let live = keyed::Fifo::<Key, Admission>::first(self)?;
        let live = unsafe {
            live.map(|(data, index)| {
                ((data.entries, (data.admission, data.ready, data.credit)), index)
            })
        };
        let (occupied, (queue, ready, credit)) = direct::Occupied::from_live(live);
        let key = occupied.key();
        let link = I::admission(unsafe { depot::raw::Proof::new(occupied.get()) });
        let owner = Queue::new(occupied.table(), key, link, queue);
        // Every published A payload is a member until this consuming selection.
        unsafe { keyed::Slot::from_source(depot::raw::Proof::new(owner)) }.remove();
        Some((occupied, queue, ready, credit))
    }

    pub(in crate::server::task) fn take_build(
        self,
    ) -> Option<(
        Turn<'a, I, Building>,
        &'a mut keyed::Fifo<Key, Admission>,
        &'a mut keyed::Fifo<Key, Building>,
        &'a mut credit::raw::Account,
    )> {
        let live = keyed::Fifo::<Key, Building>::first(self)?;
        let live = unsafe {
            live.map(|(data, index)| {
                ((data.entries, (data.admission, data.ready, data.credit)), index)
            })
        };
        let (occupied, (admission, queue, credit)) = direct::Occupied::from_live(live);
        let link = NonNull::from(I::build(unsafe {
            depot::raw::Proof::new(occupied.get())
        }));
        Some((Turn { occupied, link }, admission, queue, credit))
    }

}

// Data retains the admission FIFO and its original incoming table together.
unsafe impl<I> depot::raw::KeySource<Admission> for Data<'_, I> {
    type Key = Key;
    fn fifo(&self) -> &keyed::Fifo<Key, Admission> { self.admission }
}

unsafe impl<I> depot::raw::KeySource<Building> for Data<'_, I> {
    type Key = Key;
    fn fifo(&self) -> &keyed::Fifo<Key, Building> { self.ready }
}

pub(in crate::server::task) fn discard<I, E>(
    occupied: Occupied<'_, I>,
    ready: &mut keyed::Fifo<Key, Building>,
    admission: &mut keyed::Fifo<Key, Admission>,
    credit: &mut credit::raw::Account,
    evidence: E,
) -> Result<(), payload::Error>
where
    I: Inputs,
    E: credit::Evidence,
{
    credit.scope(|mut ledger| {
        let mut occupied = std::mem::ManuallyDrop::new(occupied);
        // This original table and account retain the selected body's custody.
        let input = unsafe { ledger.bind_mut(&mut *occupied).into_slot() };
        discard_bound(input, ready, admission, &mut ledger, evidence)
    })
}

pub(in crate::server::task) fn discard_bound<I, O, E>(
    mut input: credit::Loan<o3::mem::slot::Occupied<'_, Occupied<'_, I>>, O>,
    ready: &mut keyed::Fifo<Key, Building>,
    admission: &mut keyed::Fifo<Key, Admission>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    mut evidence: E,
) -> Result<(), payload::Error>
where
    I: Inputs,
    O: credit::Origin,
    E: credit::Evidence,
{
    let mut root = input.as_mut_ptr();
    let occupied = unsafe { root.as_mut() };
    let key = occupied.key();
    if let Some(link) = occupied.get_mut().admission_mut() {
        let link = NonNull::from(link);
        let owner = Queue::new(
            occupied.table(), key, unsafe { link.as_ref() }, admission,
        );
        // An A payload remains in its admission FIFO while published.
        unsafe { keyed::Slot::from_source(depot::raw::Proof::new(owner)) }.remove();
    } else if let Some(link) = occupied.get_mut().build_mut() {
        let link = NonNull::from(link);
        let owner = Queue::new(
            occupied.table(), key, unsafe { link.as_ref() }, ready,
        );
        if let Ok(member) = keyed::Slot::try_new(owner) {
            member.remove();
        }
    }
    let body = NonNull::from(occupied.get_mut());
    // Move only the table's exclusive handle; the payload remains in its slot.
    let vacant = unsafe { root.as_ptr().read() }.into_uninit();
    let body = unsafe { input.project(body) };
    let result = match I::release(body) {
        Some(release) => release.try_abandon(ledger, &mut evidence)
            .map_err(|error| payload::Error::Body(body::Error::Credit(error))),
        None => Ok(()),
    };
    drop(vacant);
    result
}
