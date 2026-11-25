use std::marker;

use dope::core::driver::schedule::clock::timer;
use dope_fiber::{
    abi,
    task::storage::{fixed, scope},
};
use manifold::task;
use o3::depot::arena::slab::storage::Heap;
use sark_core::{manifold, route};
use sark_http::payload::response::dispatch;

/// Selects generated route storage without changing its task identity.
#[doc(hidden)]
pub trait Storage {
    type Target: Copy;
    type Protocol<Bound>;
    type Quota<Direct, Queued>;

    type Tasks<'s, 'd, DF, SF, D, M>;
    type DirectOnly<'s, 'd, F, D>;
}

#[doc(hidden)]
pub struct Direct;

impl Storage for Direct {
    type Target = ();
    type Protocol<Bound> = Bound;
    type Quota<Direct, Queued> = Direct;

    type Tasks<'s, 'd, DF, SF, D, M> =
        scope::Owned<'s, fixed::Slab<'d, DF, { u32::MAX as usize }, D, Heap>>;
    type DirectOnly<'s, 'd, F, D> =
        scope::Owned<'s, fixed::Slab<'d, F, { u32::MAX as usize }, D, Heap>>;
}

#[doc(hidden)]
pub struct Prepared<T: task::Target>(marker::PhantomData<fn() -> T>);

impl<T: task::Target> Storage for Prepared<T> {
    type Target = T;
    type Protocol<Bound> = ();
    type Quota<Direct, Queued> = Queued;

    type Tasks<'s, 'd, DF, SF, D, M> = scope::Owned<
        's,
        fixed::schedule::Storage<'d, SF, D, T, M, fixed::schedule::queue::Owned<'d, T>>,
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

