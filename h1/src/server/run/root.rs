use dope::{
    core::driver::route::Identity,
    manifold::{
        app::env,
        network::listener::{self, handler},
        timing::interval::Interval,
    },
};

use crate::server::date;

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
#[doc(hidden)]
pub struct Root<'watch, 'w, 'd: 'w, ListenerId: Identity, DateId: Identity, A, E>
where
    A: handler::Application<'d, ListenerId, Wire = E::Wire>
        + handler::Runtime<'w, 'd, ListenerId>,
    E: env::Spec,
{
    #[pin]
    #[manifold]
    pub(super) listener: listener::Listener<'watch, 'w, 'd, ListenerId, A, E>,
    #[pin]
    #[app]
    pub(super) date: date::Root<'w, 'd, DateId>,
}

impl<'watch, 'w, 'd: 'w, ListenerId: Identity, DateId: Identity, A, E>
    Root<'watch, 'w, 'd, ListenerId, DateId, A, E>
where
    A: handler::Application<'d, ListenerId, Wire = E::Wire>
        + handler::Runtime<'w, 'd, ListenerId>,
    E: env::Spec,
{
    pub fn new(
        listener: listener::Listener<'watch, 'w, 'd, ListenerId, A, E>,
        clock: &'w date::Clock,
        interval: Interval<'d, DateId>,
    ) -> Self {
        Self { listener, date: date::Root::new(clock, interval) }
    }
}
