use std::marker;

use dope::core::{
    driver::schedule::clock::timer,
    executor::task::{
        Fiber,
        storage::{
            Scope,
            fixed::{self, schedule},
        },
    },
};
use o3::depot::arena::slab::Heap;
use sark_core::{manifold, route};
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

    type Tasks<'s, 'd, DF, SF, D> = Scope<'s, fixed::Slab<'d, DF, { u32::MAX as usize }, D, Heap>>;
    type DirectOnly<'s, 'd, F, D> = Scope<'s, fixed::Slab<'d, F, { u32::MAX as usize }, D, Heap>>;
}

#[doc(hidden)]
pub struct Prepared<T: Copy>(marker::PhantomData<fn() -> T>);

impl<T: Copy> Storage for Prepared<T> {
    type Target = T;
    type Protocol<Bound> = ();
    type Quota<Direct, Queued> = Queued;

    type Tasks<'s, 'd, DF, SF, D> = Scope<'s, schedule::Pool<'d, SF, D, T, T>>;
    type DirectOnly<'s, 'd, F, D> = ();
}

pub trait TaskRoute<'d, State, I: Copy = (), Ranges: Copy + 'd = ()>:
    manifold::Route<State, Request: route::Own<'d, I, Ranges>>
{
    type Output: dispatch::Response<
            'd,
            'd,
            Self,
            Ranges,
            Kind = Self::Kind,
            Stream = Self::Stream<'d>,
            Bound = Self::Bound<'d>,
        >;
    fn invoke_ready<'req>(
        input: (
            <Self::Request as route::Own<'d, I, Ranges>>::Ready,
            &'req State,
            timer::Timer<'d>,
        ),
    ) -> impl Fiber<'d, Output = Self::Output> + 'req
    where
        'd: 'req;
}
