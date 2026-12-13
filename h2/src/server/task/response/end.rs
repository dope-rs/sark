use crate::{
    frame::numbers::ErrorCode,
    server::{Target, task::registry},
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::depot::map::keyed::exact;
use sark_core::{
    life::{self, exchange},
    manifold::{
        stream::Boundary,
        task::{
            Loan, Quota, Storage,
            entry::{Attached, Scope},
        },
    },
};
use std::convert::Infallible;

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

impl<'d, ID, P> End<'d, conn::Id<'d, ID>>
    for (
        P,
        &mut <P::Value as Storage>::Quotas,
        &mut registry::Table,
        &mut exact::Table<crate::Key, P::Task>,
    )
where
    ID: Identity + 'd,
    P: Scope<'d, Target = Target<'d, ID>, Value: Storage>,
{
    fn advance(mut self, key: crate::Key, boundary: Boundary) -> Result<(), ErrorCode> {
        let task = self.2.entry(self.3, key).ok_or(ErrorCode::InternalError)?;
        let Some(mut entry) = self.0.entry(task.task()) else {
            task.discard();
            return Err(ErrorCode::InternalError);
        };
        let result = match boundary {
            Boundary::More if P::Value::clear_held(entry.value()).is_continue() => {
                entry.wake();
                return Ok(());
            }
            Boundary::More => Err(ErrorCode::InternalError),
            Boundary::End => Ok(()),
        };
        P::Value::cancel(entry, self.1);
        task.discard();
        result
    }

    fn cancel<M: life::Mode<conn::Id<'d, ID>, crate::Key>>(
        self,
        call: exchange::Id<conn::Id<'d, ID>, crate::Key>,
        mode: &mut M,
    ) {
        if let Some(task) = self.2.take_stream(self.3, call.stream()) {
            task.cancel(self.0, self.1, call, mode);
        }
    }
}

impl<'d, ID, R, Task, const N: usize> End<'d, conn::Id<'d, ID>>
    for (R, registry::Entry<'_, Task>, Quota<'_, N>)
where
    ID: Identity + 'd,
    R: Attached<Target = Target<'d, ID>, Value: Storage>,
{
    fn advance(mut self, _: crate::Key, boundary: Boundary) -> Result<(), ErrorCode> {
        let result = match boundary {
            Boundary::More if R::Value::clear_held(self.0.value()).is_continue() => {
                self.0.wake();
                return Ok(());
            }
            Boundary::More => Err(ErrorCode::InternalError),
            Boundary::End => Ok(()),
        };
        self.2.release(self.0.vacate());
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
