use crate::{
    frame::numbers,
    server::{
        self,
        task::{self, registry},
    },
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
    depot::{self, arena::slab::external, index::Initialized, map::direct},
};
use sark_core::{
    life::{self, exchange},
    manifold::task::{Body, Storage},
};
use std::{convert::Infallible, pin::Pin};

pub trait End<'d, C: Copy>: Sized {
    /// # Safety
    /// key names this same registered, initialized, held Body.
    unsafe fn resume(self, key: stream::Key) -> Result<(), (Self, numbers::ErrorCode)>;
    /// # Safety
    /// call names the initialized task in this same Scope and registry.
    unsafe fn cancel<M: life::Mode<C, stream::Key>>(
        self,
        call: exchange::Id<C, stream::Key>,
        mode: &mut M,
    );
}

impl<'d, C: Copy> End<'d, C> for Infallible {
    unsafe fn resume(self, _: stream::Key) -> Result<(), (Self, numbers::ErrorCode)> {
        match self {}
    }
    unsafe fn cancel<M: life::Mode<C, stream::Key>>(
        self,
        _: exchange::Id<C, stream::Key>,
        _: &mut M,
    ) {
        match self {}
    }
}

impl<'brand, 'd, ID, Flat> End<'d, conn::Id<'d, ID>>
    for (
        Pin<
            &mut Scope<
                'brand,
                schedule::Pool<'d, Flat, ID, server::Target<'d, ID>, server::Target<'d, ID>>,
            >,
        >,
        &mut Flat::Quotas,
        &mut registry::Table,
        &mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
    )
where
    ID: Identity + 'd,
    Flat: Storage<'d> + task::raw::BodyResume<'d, ID>,
{
    unsafe fn resume(mut self, key: stream::Key) -> Result<(), (Self, numbers::ErrorCode)> {
        let Some(task) = self.2.entry(self.3, key) else {
            return Err((self, numbers::ErrorCode::InternalError));
        };
        let mut entries = self.0.as_mut().scope();
        let entry: schedule::raw::Record<
            '_,
            'd,
            Flat,
            server::Target<'d, ID>,
            schedule::raw::Attached<'_, 'd, server::Target<'d, ID>>,
        > = unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((entries.as_mut(), task.task().position()))
        }
        .into();
        unsafe { Flat::resume(entry) };
        Ok(())
    }

    unsafe fn cancel<M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    ) {
        if let Some(task) = self.2.take_stream(self.3, call.stream()) {
            unsafe { task.cancel(self.0.scope(), self.1, call, mode) };
        }
    }
}

impl<'slot, 'reg, 'quota, 'd, ID, F, Case, S, Task, const N: usize> End<'d, conn::Id<'d, ID>>
    for (
        schedule::raw::Record<
            'slot,
            'd,
            F,
            server::Target<'d, ID>,
            schedule::raw::Attached<'slot, 'd, server::Target<'d, ID>>,
            Case,
        >,
        registry::Entry<'reg, Task>,
        [&'quota mut u32; N],
    )
where
    ID: Identity + 'd,
    Case: schedule::raw::Variant<F, Value = Body<Case, S>>,
{
    unsafe fn resume(mut self, _: stream::Key) -> Result<(), (Self, numbers::ErrorCode)> {
        self.0.value().clear_held();
        drop(self.1);
        self.0.wake();
        Ok(())
    }

    unsafe fn cancel<M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    ) {
        self.1.discard();
        let target = self.0.discard();
        for left in self.2 {
            *left += 1;
        }
        if target.unreported() {
            mode.observe(life::Event::TaskCancelled(call));
        }
    }
}
