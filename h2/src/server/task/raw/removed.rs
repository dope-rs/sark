use crate::{
    server::{self, task::registry},
    stream,
};
use dope::{
    core::{
        driver::route::Identity,
        executor::task::storage::{
            Scope,
            fixed::{self, schedule},
        },
    },
    manifold::network::listener::conn,
};
use o3::{
    base::num::Epoch,
    depot::{self, arena::slab::external, index::Initialized},
};
use sark_core::{
    life::{self, exchange},
    manifold::task,
};
use std::{marker::PhantomData, pin::Pin};

pub struct Removed<'a, T> {
    pub(in crate::server::task) task: T,
    pub(in crate::server::task) borrow: PhantomData<&'a mut registry::Table>,
}

impl<T> Removed<'_, T> {
    pub fn task(&self) -> &T {
        &self.task
    }
}

impl<'brand, 'd, ID: Identity + 'd> Removed<'_, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>> {
    /// # Safety
    /// This removed task belongs to the initialized scope and its original quotas.
    pub unsafe fn cancel<Flat: task::Storage<'d>, M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self,
        mut entries: Scope<
            'brand,
            Pin<&mut schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>>,
        >,
        quotas: &mut Flat::Quotas,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    ) {
        let target = {
            let entry = unsafe {
                depot::raw::Proof::<_, Initialized<()>>::new((
                    entries.as_mut(),
                    self.task.position(),
                ))
            }
            .into();
            let target = Flat::cancel(entry, quotas);
            drop(self);
            target
        };
        if target.unreported() {
            mode.observe(life::Event::TaskCancelled(call));
        }
    }
}
