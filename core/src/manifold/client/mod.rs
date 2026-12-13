use dope_core::driver::{Local, schedule::ready::wake::Address};
use dope_core::executor::root;
use std::{pin::Pin, task::Poll};

pub mod event;
pub mod io;

#[must_use]
pub trait Operation<'d> {
    type Output;

    fn poll(self: Pin<&mut Self>, driver: &mut Local<'d>, wake: Address<'d>) -> Poll<Self::Output>;
}

#[must_use]
#[pin_project::pin_project]
#[repr(transparent)]
pub struct Run<T>(#[pin] pub T);

impl<'d, T: Operation<'d>> root::Root<'d> for Run<T> {
    const ADMITTED: bool = true;
    type Output = T::Output;

    fn poll(call: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (task, target, _, driver) = call.into_parts();
        task.project().0.poll(driver, target.into())
    }
}
