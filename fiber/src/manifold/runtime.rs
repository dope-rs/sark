use std::marker;

use dope::core::driver::schedule::clock::timer;
use dope_fiber::{
    abi,
    task::storage::{fixed, scope},
};
use o3::depot::arena::slab::storage::Heap;
use sark_core::route;
use sark_http::payload::response::dispatch;

/// Selects generated route storage without changing its task identity.
#[doc(hidden)]
pub trait Storage {
    type Target: Copy;
    type Protocol<Bound>;
    type Quota<Direct, Queued>;

    type Tasks<'s, 'd, DF, SF, D>;
    type DirectOnly<'s, 'd, F, D>;
}

#[doc(hidden)]
pub struct Direct;

impl Storage for Direct {
    type Target = ();
    type Protocol<Bound> = Bound;
    type Quota<Direct, Queued> = Direct;

    type Tasks<'s, 'd, DF, SF, D> =
        scope::Owned<'s, fixed::Slab<'d, DF, { u32::MAX as usize }, D, Heap>>;
    type DirectOnly<'s, 'd, F, D> =
        scope::Owned<'s, fixed::Slab<'d, F, { u32::MAX as usize }, D, Heap>>;
}

#[doc(hidden)]
pub struct Prepared<T: Copy>(marker::PhantomData<fn() -> T>);

impl<T: Copy> Storage for Prepared<T> {
    type Target = T;
    type Protocol<Bound> = ();
    type Quota<Direct, Queued> = Queued;

    type Tasks<'s, 'd, DF, SF, D> = scope::Owned<
        's,
        fixed::schedule::Storage<'d, SF, D, T, T>,
    >;
    type DirectOnly<'s, 'd, F, D> = ();
}

pub trait TaskRoute<'d, State>: Sized {
    type Request: route::Own;
    type Output: dispatch::Response<'d, 'd, Self>;
    type Reject: Into<route::Reject>;

    fn invoke_task<'req>(
        input: (
            <Self::Request as route::Own>::Input<'d>,
            &'req State,
            timer::Timer<'d>,
        ),
    ) -> impl abi::Fiber<'d, Output = Result<Self::Output, Self::Reject>> + 'req
    where
        'd: 'req;
}

