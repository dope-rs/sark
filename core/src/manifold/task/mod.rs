//! Protocol-neutral task capabilities owned by a multiplexed application.

use dope_core::driver::schedule::clock::timer::Timer;
use dope_fiber::task::{
    Stream, context,
    storage::fixed::schedule::entry::{Record, Vacant},
};
use o3::{base::num, mem::slot};
use sark_http::payload::response::dispatch::chunk::Chunk;
use std::{convert::Infallible, ops::ControlFlow, pin::Pin, task::Poll};

use crate::manifold::stream::Boundary;

pub mod app;
pub mod response;

pub struct Handler<'a, 'env, 'd, K, S> {
    pub make: &'a K,
    pub state: &'a &'env S,
    pub timer: &'a Timer<'d>,
}

#[pin_project::pin_project]
#[repr(C)]
pub struct Head<Tag, O, Id> {
    pub tag: Tag,
    pub completed: O,
    pub id: Id,
}

pub struct Body<Tag, S, Held = bool> {
    pub tag: Tag,
    pub held: Held,
    pub stream: S,
}

#[must_use]
pub enum Chunked<'d, E> {
    Held,
    Pending,
    Done,
    Item(Result<(Chunk<'d>, Boundary), E>),
}

impl<'d, E> Chunked<'d, E> {
    pub fn poll<S, W: num::raw::Word>(
        mut arm: slot::Arm<'_, slot::Leaf<context::Child<S, bool>>, W>,
        admit: context::Admission<'_, '_, 'd>,
    ) -> Self
    where
        S: Stream<'d>,
        S::Item: TryInto<Chunk<'d>, Error = E>,
    {
        if arm.value().metadata {
            return Self::Held;
        }
        let (item, mut arm) = match admit.advance(arm) {
            Poll::Pending => return Self::Pending,
            Poll::Ready(ControlFlow::Break(_)) => return Self::Done,
            Poll::Ready(ControlFlow::Continue(next)) => next,
        };
        let chunk = match item.try_into() {
            Ok(chunk) => chunk,
            Err(error) => return Self::Item(Err(error)),
        };
        let mut body = arm.value();
        *body.as_mut().metadata_mut() = true;
        let boundary = if body.child.is_final() {
            Boundary::End
        } else {
            Boundary::More
        };
        Self::Item(Ok((chunk, boundary)))
    }
}

/// The initialized queued fields and their route counters have one owner.
pub trait Storage<'d>: Sized {
    type Quotas;
    fn clear_held(self: Pin<&mut Self>) -> ControlFlow<()>;

    fn cancel<'slot, Target: Copy, Source: 'slot>(
        entry: Record<'slot, 'd, Self, Target, Source>,
        quotas: &mut Self::Quotas,
    ) -> Target;
}

pub trait Charge<Quotas, const COUNT: usize> {
    fn counters(quotas: &mut Quotas) -> [&mut u32; COUNT];
}

#[must_use]
pub struct Available<'a, const COUNT: usize>([&'a mut u32; COUNT]);

impl<'a, const COUNT: usize> Available<'a, COUNT> {
    pub fn charge(mut self) -> Quota<'a, COUNT> {
        let () = <Quota<'a, COUNT>>::VALID;
        for left in &mut self.0 {
            **left -= 1;
        }
        Quota(self.0)
    }
}

#[repr(transparent)]
pub struct Quota<'a, const COUNT: usize>([&'a mut u32; COUNT]);

impl<'a, const COUNT: usize> Quota<'a, COUNT> {
    const VALID: () = assert!(COUNT <= 1);

    pub const fn new(counters: [&'a mut u32; COUNT]) -> Self {
        let () = Self::VALID;
        Self(counters)
    }

    pub fn available(counters: [&'a mut u32; COUNT]) -> Option<Available<'a, COUNT>> {
        let () = Self::VALID;
        for left in &counters {
            if **left == 0 {
                return None;
            }
        }
        Some(Available(counters))
    }

    /// Discard the selected pinned product before returning its exact route quota.
    pub fn discard<'slot, 'd, F, Target: Copy, S: 'slot, const DETACHED: bool>(
        self,
        entry: Record<'slot, 'd, F, Target, S, DETACHED>,
    ) -> Target {
        let target = entry.discard();
        self.refund();
        target
    }

    pub fn release<'slot, 'd, F, Target: Copy, S: 'slot, const DETACHED: bool>(
        self,
        entry: Vacant<'slot, 'd, F, Target, S, DETACHED>,
    ) {
        drop(entry);
        self.refund();
    }

    pub fn refund(self) {
        for left in self.0 {
            *left += 1;
        }
    }
}

impl<'d> Storage<'d> for Infallible {
    type Quotas = ();
    fn clear_held(self: Pin<&mut Self>) -> ControlFlow<()> {
        match *self.as_ref().get_ref() {}
    }

    fn cancel<'slot, Target: Copy, Source: 'slot>(
        mut entry: Record<'slot, 'd, Self, Target, Source>,
        _: &mut (),
    ) -> Target {
        match *entry.value().as_ref().get_ref() {}
    }
}
