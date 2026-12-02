//! Protocol-neutral task capabilities owned by a multiplexed application.

pub mod app;
mod error;
pub mod request;
pub mod response;

pub use error::Error;

#[pin_project::pin_project]
#[repr(C)]
pub struct Future<'d, Tag, F> {
    pub tag: Tag,
    #[pin]
    pub future: F,
    pub id: sark_http::request::Id<'d>,
}

#[pin_project::pin_project]
#[repr(C)]
pub struct Head<'d, Tag, O> {
    pub tag: Tag,
    pub completed: O,
    pub id: sark_http::request::Id<'d>,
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
    pub id: sark_http::request::Id<'d>,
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
    Case: dope_core::executor::task::storage::fixed::schedule::selected::Variant<F>,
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

pub trait Place<'d, const ROUTE: usize, const COUNT: usize>: Storage<'d> {
    type Future;
    type Tag: Copy
        + dope_core::executor::task::storage::fixed::schedule::selected::Variant<
            Self,
            Value = Future<'d, Self::Tag, Self::Future>,
        >;
    const TAG: Self::Tag;
    fn quota(quotas: &mut Self::Quotas) -> [&mut u32; COUNT];
    fn install<'slot, 's, D, T: Copy, Source: 'slot>(
        admission: dope_core::executor::task::storage::fixed::schedule::Admission<
            'slot,
            's,
            'd,
            Self,
            D,
            T,
            Source,
        >,
        future: Self::Future,
        id: sark_http::request::Id<'d>,
        target: T,
    ) -> (
        dope_core::executor::task::storage::fixed::schedule::Id<'s, 'd, D>,
        dope_core::executor::task::storage::fixed::schedule::selected::State<
            'slot,
            'd,
            Self,
            T,
            Source,
            Self::Tag,
        >,
    ) {
        admission.install::<Self::Tag>(
            Future {
                tag: Self::TAG,
                future,
                id,
            },
            target,
        )
    }

    fn insert<'slot, 's, D, T: Copy, Source: 'slot>(
        admission: dope_core::executor::task::storage::fixed::schedule::Admission<
            'slot,
            's,
            'd,
            Self,
            D,
            T,
            Source,
        >,
        future: Self::Future,
        id: sark_http::request::Id<'d>,
        target: T,
    ) -> dope_core::executor::task::storage::fixed::schedule::Id<'s, 'd, D> {
        let (id, state) = Self::install(admission, future, id, target);
        o3::mem::Return::return_item(state, ());
        id
    }
}
