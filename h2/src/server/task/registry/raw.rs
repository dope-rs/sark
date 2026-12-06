use crate::{
    server::task::{self, registry::Table},
    stream,
};
use dope::{
    core::{
        driver::route::Identity,
        executor::task::storage::{Scope, fixed},
    },
    manifold::network::listener::conn,
};
use o3::{
    base::num::Epoch,
    depot::{self, arena::slab::external, index::Initialized},
};
use sark_core::{
    life::{self, exchange},
    manifold::task::Storage,
};
use std::{marker::PhantomData, pin::Pin};

pub struct Removed<'a, T> {
    pub(super) task: T,
    pub(super) borrow: PhantomData<&'a mut Table>,
}

impl<T> Removed<'_, T> {
    pub fn task(&self) -> &T {
        &self.task
    }
}

impl<'brand, 'd, ID: Identity + 'd> Removed<'_, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>> {
    /// # Safety
    /// This removed task belongs to the initialized scope and its original quotas.
    pub unsafe fn cancel<Flat: Storage<'d>, M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self,
        mut entries: Scope<'brand, Pin<&mut task::Pool<'d, Flat, ID>>>,
        quotas: &mut Flat::Quotas,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    ) {
        let target = {
            let entry = unsafe {
                depot::raw::Proof::<_, Initialized<()>>::new((entries.as_mut(), &self.task))
            }
            .into();
            Flat::cancel(entry, quotas)
        };
        if target.report.is_pending() {
            mode.observe(life::Event::TaskCancelled(call));
        }
    }
}
