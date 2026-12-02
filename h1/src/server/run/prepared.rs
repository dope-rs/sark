use std::marker;

use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::manifold::app::{creation, env, receive};
use dope::manifold::network::connection::egress::exec;
use dope::manifold::network::connection::pool::change;
use dope::manifold::network::connection::pool::recv::input;
use dope::manifold::network::listener;
use dope::manifold::network::listener::handler;
use dope::manifold::timing::interval;
use dope::net::Listen;
use dope::net::link::egress::data;

use super::Root;
use crate::server::date;

pub struct Prepared<'w, 'd: 'w, ListenerId, DateId, E, R, B, K: Copy + 'd, M: exec::Mode, I>
where
    ListenerId: Identity,
    DateId: Identity,
    E: env::Spec,
    E::Transport: Listen,
    B: data::raw::Payload<'d> + 'd,
{
    pub(super) listener: listener::Prepared<'w, 'd, ListenerId, E, R, B, K, M>,
    pub(super) clock: &'w date::Clock,
    pub(super) date: interval::Interval<'d, DateId>,
    pub(super) input: marker::PhantomData<fn() -> I>,
}

impl<'w, 'd: 'w, ListenerId, DateId, E, R, B, K: Copy + 'd, M: exec::Mode, I>
    Prepared<'w, 'd, ListenerId, DateId, E, R, B, K, M, I>
where
    ListenerId: Identity + 'd,
    DateId: Identity,
    E: env::Spec,
    E::Transport: Listen,
    E::Wire: dope::manifold::network::wire::Spec + 'd,
    R: change::Prepare<'w, 'd, ListenerId, E::Wire>,
    B: data::raw::Payload<'d> + 'd,
    I: input::Mode<E::Wire> + receive::Resources,
{
    pub fn binding(&self, driver: driver::Reference<'d>) -> driver::Binding<'d> {
        self.listener.binding(driver)
    }

    pub fn build<'watch, A>(
        self,
        app: A,
        watch: &'watch listener::Watch<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        Root<'w, 'd, DateId, listener::Listener<'watch, 'w, 'd, ListenerId, A, E>>,
        creation::Error,
    >
    where
        A: handler::Application<
                'w,
                'd,
                ListenerId,
                Wire = E::Wire,
                Input = I,
                Egress = B,
                EgressTag = K,
                EgressMode = M,
            >,
    {
        let listener = self.listener.build(app, watch, driver)?;
        Ok(Root::new(listener, self.clock, self.date))
    }
}
