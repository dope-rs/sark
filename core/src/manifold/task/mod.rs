//! Protocol-neutral task capabilities owned by a multiplexed application.

use dope_core::executor::task::storage::fixed::schedule::selected;
use sark_http::request;

pub mod app;
mod error;
pub mod response;

pub use error::Error;

#[pin_project::pin_project]
#[repr(C)]
pub struct Head<'d, Tag, O> {
    pub tag: Tag,
    pub completed: O,
    pub id: request::Id<'d>,
}

#[pin_project::pin_project]
#[repr(C)]
pub struct Body<Tag, S> {
    pub tag: Tag,
    pub held: bool,
    #[pin]
    pub stream: S,
}

impl<Tag, S> Body<Tag, S> {
    pub fn clear_held(self: core::pin::Pin<&mut Self>) {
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
        entry: dope_core::executor::task::storage::fixed::schedule::Entry<
            'slot,
            'd,
            Self,
            Target,
            Source,
        >,
        quotas: &mut Self::Quotas,
    ) -> Target;
}

impl<'d> Storage<'d> for core::convert::Infallible {
    type Quotas = ();
    fn cancel<'slot, Target: Copy, Source: 'slot>(
        mut entry: dope_core::executor::task::storage::fixed::schedule::Entry<
            'slot,
            'd,
            Self,
            Target,
            Source,
        >,
        _: &mut (),
    ) -> Target {
        match *entry.value().as_ref().get_ref() {}
    }
}

/// Discard the selected pinned product before returning its exact route quota.
pub fn cancel<'slot, 'd, F, Target: Copy, Source: 'slot, Case, const COUNT: usize>(
    entry: dope_core::executor::task::storage::fixed::schedule::Entry<
        'slot,
        'd,
        F,
        Target,
        Source,
        Case,
    >,
    quota: [&mut u32; COUNT],
) -> Target
where
    Case: selected::Variant<F>,
{
    const {
        assert!(COUNT <= 1);
    }
    let target = entry.discard();
    for remaining in quota {
        *remaining += 1;
    }
    target
}

pub trait Place<'d, R, const ROUTE: usize, const COUNT: usize>: Storage<'d> {
    type Route;
    type Output: sark_http::payload::response::dispatch::Response<
            'd,
            'd,
            Self::Route,
            core::convert::Infallible,
        >;
    type Future: dope_core::executor::task::Fiber<'d, Output = Self::Output>;
    type Terminal;
    type Tag: Copy
        + selected::Variant<Self, Value = selected::Future<Self::Tag, Self::Future, request::Id<'d>>>;
    const TAG: Self::Tag;
}
