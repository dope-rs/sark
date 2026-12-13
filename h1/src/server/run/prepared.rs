use std::marker;

use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::manifold::app::env::quota;
use dope::manifold::app::{creation, env, receive};
use dope::manifold::network::conn::egress::exec;
use dope::manifold::network::conn::pool::change;
use dope::manifold::network::listener;
use dope::manifold::network::listener::{handler, native, topology};
use dope::manifold::timing::interval;
use dope::net::link::egress::data;
use dope::net::{Listen, Transport};

use crate::server::run::Root;
use sark_core::http::field::date;

type Service<'watch, 'w, 'd, Date, ID, A, E> =
    Root<'w, 'd, Date, listener::Listener<'watch, 'w, 'd, topology::Bundle<ID, A, E>>>;

pub struct Prepared<'w, 'd, ListenerId, DateId, E, R, B, K: Copy, M: exec::Mode, I>
where
    ListenerId: Identity,
    DateId: Identity,
    E: env::Spec,
    E::Transport: Listen<Prepared: quota::Family>,
    B: data::Payload<'d>,
{
    pub(super) listener: topology::Prepared<'w, 'd, ListenerId, E, R, B, K, M>,
    pub(super) clock: &'w date::Clock,
    pub(super) date: interval::Interval<'d, DateId>,
    pub(super) input: marker::PhantomData<fn() -> I>,
}

impl<'w, 'd, ListenerId, DateId, E, R, B, K: Copy, M: exec::Mode, I>
    Prepared<'w, 'd, ListenerId, DateId, E, R, B, K, M, I>
where
    ListenerId: Identity + 'd,
    DateId: Identity,
    E: env::Spec,
    E::Transport: Listen<Prepared: quota::Family>,
    E::Wire: 'd,
    R: change::Prepare<'w, 'd, ListenerId, E::Wire>,
    B: data::Payload<'d>,
{
    pub fn binding(&self, driver: driver::Reference<'d>) -> driver::Binding<'d> {
        self.listener.binding(driver)
    }

    pub fn build<'watch, A>(
        self,
        app: A,
        watch: &'watch listener::Watch<'d>,
        driver: &mut driver::Local<'d>,
        domains: &'d mut <I as receive::Resources>::Domains,
    ) -> Result<Service<'watch, 'w, 'd, DateId, ListenerId, A, E>, creation::Error>
    where
        E::Native: native::Listen<E::Transport>,
        I: receive::Mode<E::Wire>,
        A: handler::Application<
                'w,
                'd,
                ListenerId,
                Wire = E::Wire,
                Native = E::Native,
                Input = I,
                Egress = B,
                EgressTag = K,
                EgressMode = M,
            >,
        A::Peer: handler::For<<E::Transport as Transport>::Prepared>,
    {
        let listener = self.listener.build(app, watch, driver, domains)?;
        Ok(Root::new(listener, self.clock, self.date))
    }
}
