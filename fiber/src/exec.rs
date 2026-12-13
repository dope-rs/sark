use std::{
    ops::ControlFlow,
    task::{Poll, ready},
};

use dope::core::driver::{
    Local,
    schedule::{app, ready::Target},
};
use dope_fiber::task::{
    Fiber, Stream,
    context::{Admission, Child, Context, PollCall},
};
use o3::{base::num, mem::slot};
use sark_core::{
    http::payload::response::dispatch::chunk::Chunk,
    manifold::{
        client::Operation,
        stream::Boundary,
        task::exec::{Advance, Chunked, Invoke},
    },
};

use crate::task::Slot;

#[must_use]
#[pin_project::pin_project]
#[repr(transparent)]
pub struct Task<T>(#[pin] pub T);

impl<'d, T: Operation<'d>> Fiber<'d> for Task<T> {
    type Output = T::Output;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (task, cx) = call.into_parts();
        let wake = cx.completion();
        task.project().0.poll(cx.driver(), wake)
    }
}

type Arm<'a, F, M, W> = slot::Arm<'a, slot::Leaf<Child<F, M>>, W>;

impl<'d, F: Fiber<'d>, M: Copy, W: num::raw::Word> Invoke<'d, M> for Slot<Arm<'_, F, M, W>> {
    type Output = F::Output;

    fn invoke(
        self,
        target: Target<'d>,
        work: app::Work<'_, 'd>,
        permit: app::Permit<'_, 'd>,
        driver: &mut Local<'d>,
    ) -> Poll<(Self::Output, M)> {
        Context::new(target, work, driver)
            .admitted(permit)
            .invoke(self.0)
    }
}

impl<'d, S: Stream<'d>, M: Copy, W: num::raw::Word> Advance<'d, M> for Slot<Arm<'_, S, M, W>> {
    type Item = S::Item;

    fn advance(
        self,
        target: Target<'d>,
        work: app::Work<'_, 'd>,
        permit: app::Permit<'_, 'd>,
        driver: &mut Local<'d>,
    ) -> Poll<ControlFlow<M, (Self::Item, Self)>> {
        let mut cx = Context::new(target, work, driver);
        Poll::Ready(match ready!(cx.admitted(permit).advance(self.0)) {
            ControlFlow::Break(metadata) => ControlFlow::Break(metadata),
            ControlFlow::Continue((item, arm)) => ControlFlow::Continue((item, Self(arm))),
        })
    }

    fn metadata_mut(&mut self) -> &mut M {
        self.0.value().metadata_mut()
    }
}

impl<S, W: num::raw::Word> Slot<Arm<'_, S, bool, W>> {
    pub fn chunk<'d, E>(mut self, admit: Admission<'_, '_, 'd>) -> Chunked<'d, E>
    where
        S: Stream<'d>,
        S::Item: TryInto<Chunk<'d>, Error = E>,
    {
        if self.0.value().metadata {
            return Chunked::Held;
        }
        let (item, mut arm) = match admit.advance(self.0) {
            Poll::Pending => return Chunked::Pending,
            Poll::Ready(ControlFlow::Break(_)) => return Chunked::Done,
            Poll::Ready(ControlFlow::Continue(next)) => next,
        };
        let chunk = match item.try_into() {
            Ok(chunk) => chunk,
            Err(error) => return Chunked::Item(Err(error)),
        };
        let mut body = arm.value();
        *body.as_mut().metadata_mut() = true;
        let boundary = if body.child.is_final() {
            Boundary::End
        } else {
            Boundary::More
        };
        Chunked::Item(Ok((chunk, boundary)))
    }
}
