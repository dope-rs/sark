//! Protocol-neutral task capabilities owned by a multiplexed application.

use dope_core::{driver::schedule::clock::timer::Timer, executor::task::storage::fixed::schedule};
use sark_http::request;
use std::{convert::Infallible, pin::Pin};

pub mod app;
mod error;
pub mod response;

pub use error::Error;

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

#[pin_project::pin_project]
#[repr(C)]
pub struct Body<Tag, S, Held = bool> {
    pub tag: Tag,
    pub held: Held,
    #[pin]
    pub stream: S,
}

impl<Tag, S> Body<Tag, S> {
    pub fn clear_held(self: Pin<&mut Self>) {
        *self.project().held = false;
    }
}

#[repr(C)]
pub struct Fixed<'d, Tag, O> {
    pub tag: Tag,
    pub id: request::Id<'d>,
    pub output: O,
}

/// The initialized queued fields and their route counters have one owner.
pub trait Storage<'d>: Sized {
    type Quotas;
    fn cancel<'slot, Target: Copy, Source: 'slot>(
        entry: schedule::raw::Record<
            'slot,
            'd,
            Self,
            Target,
            schedule::raw::Attached<'slot, 'd, Source>,
        >,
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
        for left in &mut self.0 {
            **left -= 1;
        }
        Quota(self.0)
    }
}

#[repr(transparent)]
pub struct Quota<'a, const COUNT: usize>([&'a mut u32; COUNT]);

impl<'a, const COUNT: usize> Quota<'a, COUNT> {
    pub const fn new(counters: [&'a mut u32; COUNT]) -> Self {
        const { assert!(COUNT <= 1) };
        Self(counters)
    }

    pub fn available(counters: [&'a mut u32; COUNT]) -> Option<Available<'a, COUNT>> {
        for left in &counters {
            if **left == 0 {
                return None;
            }
        }
        Some(Available(counters))
    }

    /// Discard the selected pinned product before returning its exact route quota.
    pub fn discard<'slot, 'd, F, Target: Copy, Place, Case>(
        self,
        entry: schedule::raw::Record<'slot, 'd, F, Target, Place, Case>,
    ) -> Target
    where
        Place: schedule::raw::Placement<'slot, 'd>,
        Case: schedule::raw::Variant<F>,
    {
        let target = entry.discard();
        self.refund();
        target
    }

    pub fn release<'slot, 'd, F, Target: Copy, Place>(
        self,
        entry: schedule::raw::Vacant<'slot, 'd, F, Target, Place>,
    ) where
        Place: schedule::raw::Placement<'slot, 'd>,
    {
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
    fn cancel<'slot, Target: Copy, Source: 'slot>(
        mut entry: schedule::raw::Record<
            'slot,
            'd,
            Self,
            Target,
            schedule::raw::Attached<'slot, 'd, Source>,
        >,
        _: &mut (),
    ) -> Target {
        match *entry.value().as_ref().get_ref() {}
    }
}
