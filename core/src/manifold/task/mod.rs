//! Protocol-neutral task capabilities owned by a multiplexed application.

use dope_core::executor::task::storage::fixed::schedule;
use sark_http::request;
use std::{convert::Infallible, pin::Pin};

pub mod app;
mod error;
pub mod response;

pub use error::Error;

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

    /// Discard the selected pinned product before returning its exact route quota.
    fn discard<'slot, Target: Copy, Source: 'slot, Case, const COUNT: usize>(
        entry: schedule::raw::Record<
            'slot,
            'd,
            Self,
            Target,
            schedule::raw::Attached<'slot, 'd, Source>,
            Case,
        >,
        quota: [&mut u32; COUNT],
    ) -> Target
    where
        Case: schedule::raw::Variant<Self>,
    {
        const {
            assert!(COUNT <= 1);
        }
        let target = entry.discard();
        for left in quota {
            *left += 1;
        }
        target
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
