use crate::{
    frame::numbers::ErrorCode,
    server::task::{self, registry},
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use dope_fiber::task::storage::{Scope, fixed};
use o3::{
    base::num::Epoch,
    depot::{arena::slab::external, map::keyed::exact},
};
use sark_core::{
    life::{self, exchange},
    manifold::{
        stream::Boundary,
        task::{Quota, Storage},
    },
};
use std::{convert::Infallible, pin::Pin};

pub trait End<'d, C: Copy>: Sized {
    fn advance(self, key: crate::Key, boundary: Boundary) -> Result<(), ErrorCode>;

    fn cancel<M: life::Mode<C, crate::Key>>(self, call: exchange::Id<C, crate::Key>, mode: &mut M);
}

impl<'d, C: Copy> End<'d, C> for Infallible {
    fn advance(self, _: crate::Key, _: Boundary) -> Result<(), ErrorCode> {
        match self {}
    }
    fn cancel<M: life::Mode<C, crate::Key>>(self, _: exchange::Id<C, crate::Key>, _: &mut M) {
        match self {}
    }
}

impl<'brand, 'd, ID, Flat> End<'d, conn::Id<'d, ID>>
    for (
        Pin<&mut Scope<'brand, task::Pool<'d, Flat, ID>>>,
        &mut Flat::Quotas,
        &mut registry::Table,
        &mut exact::Table<crate::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
    )
where
    ID: Identity + 'd,
    Flat: Storage<'d>,
{
    fn advance(self, key: crate::Key, boundary: Boundary) -> Result<(), ErrorCode> {
        let task = self.2.entry(self.3, key).ok_or(ErrorCode::InternalError)?;
        let mut entries = self.0.reborrow();
        let Some(mut entry) = entries.entry(task.task()) else {
            task.discard();
            return Err(ErrorCode::InternalError);
        };
        let result = match boundary {
            Boundary::More if Flat::clear_held(entry.value()).is_continue() => {
                entry.wake();
                return Ok(());
            }
            Boundary::More => Err(ErrorCode::InternalError),
            Boundary::End => Ok(()),
        };
        Flat::cancel(entry, self.1);
        task.discard();
        result
    }

    fn cancel<M: life::Mode<conn::Id<'d, ID>, crate::Key>>(
        self,
        call: exchange::Id<conn::Id<'d, ID>, crate::Key>,
        mode: &mut M,
    ) {
        if let Some(task) = self.2.take_stream(self.3, call.stream()) {
            task.cancel(self.0.reborrow(), self.1, call, mode);
        }
    }
}

impl<'slot, 'd, ID, F, Task, const N: usize> End<'d, conn::Id<'d, ID>>
    for (
        super::Held<'slot, 'd, F, ID>,
        registry::Entry<'_, Task>,
        Quota<'_, N>,
    )
where
    ID: Identity + 'd,
    F: Storage<'d>,
{
    fn advance(mut self, _: crate::Key, boundary: Boundary) -> Result<(), ErrorCode> {
        let result = match boundary {
            Boundary::More if F::clear_held(self.0.value()).is_continue() => {
                self.0.wake();
                return Ok(());
            }
            Boundary::More => Err(ErrorCode::InternalError),
            Boundary::End => Ok(()),
        };
        self.2.discard(self.0);
        self.1.discard();
        result
    }

    fn cancel<M: life::Mode<conn::Id<'d, ID>, crate::Key>>(
        self,
        call: exchange::Id<conn::Id<'d, ID>, crate::Key>,
        mode: &mut M,
    ) {
        self.1.discard();
        let target = self.2.discard(self.0);
        if target.report.is_pending() {
            mode.observe(life::Event::TaskCancelled(call));
        }
    }
}
