use std::marker;

use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::core::driver::settings;
use dope::core::driver::settings::{claim, errors};
use dope::core::io::socket::Listener;
use dope::manifold::app::{creation, env, receive};
use dope::manifold::network::conn::egress::exec;
use dope::manifold::network::conn::pool::change;
use dope::manifold::network::conn::pool::recv::input;
use dope::manifold::network::listener::{Domain, Install, handler};
use dope::manifold::network::wire;
use dope::manifold::network::wire::domain;
use dope::manifold::timing;
use dope::manifold::timing::interval;
use dope::net::link::egress::data;
use dope::net::tcp::Tcp;
use dope::runtime::random::HashState;
use dope::{core, net};
use sark_core::life::session;

use crate::server::{
    deadline::policies,
    listener::Config,
    run::{Prepared, prepare},
};
use sark_http::field::date;

type Installation<'w, ID, W, P, R, D> = (Install<'w, ID, env::Bundle<Tcp, W, P>, R>, D);

type Preparation<'w, 'd, ID, Date, W, P, R, B, K, M, I, D> = Result<
    (
        Prepared<'w, 'd, ID, Date, env::Bundle<Tcp, W, P>, R, B, K, M, I>,
        D,
    ),
    creation::Error,
>;

/// Complete HTTP/1 server topology for one listener and Date clock.
pub struct Plan<
    ListenerId: Identity,
    DateId: Identity,
    P,
    I = receive::Coupled,
    D = policies::Input,
> where
    P: settings::Profile + timing::Policy,
    I: receive::Resources,
{
    listener: Config<ListenerId, P>,
    bound: Option<Listener>,
    input: marker::PhantomData<fn() -> (I, DateId)>,
    deadline: D,
}

impl<ListenerId: Identity, DateId: Identity, P, I, D> Plan<ListenerId, DateId, P, I, D>
where
    P: settings::Profile + timing::Policy,
    I: receive::Resources,
{
    pub(crate) fn new(listener: Config<ListenerId, P>, deadline: D) -> Self {
        Self {
            listener,
            bound: None,
            input: marker::PhantomData,
            deadline,
        }
    }

    #[must_use]
    pub fn with_bound(mut self, listener: Listener) -> Self {
        self.bound = Some(listener);
        self
    }

    /// Sets the validated maximum connection age and drain window.
    pub fn session(mut self, config: session::Config) -> Self {
        self.listener = self.listener.with_age(config);
        self
    }

    /// Replaces the static exchange-deadline policy without changing resources.
    pub fn policy<N>(self, deadline: N) -> Plan<ListenerId, DateId, P, I, N> {
        Plan {
            listener: self.listener,
            bound: self.bound,
            input: self.input,
            deadline,
        }
    }

    /// Allocates the selected wire owner for an existing storage tree.
    pub fn owner<W>(&self) -> Result<domain::Owner<W, ListenerId>, net::Resource>
    where
        W: wire::Spec,
        W::Bootstrap: domain::Allocate<W>,
    {
        let capacity = self.listener.listener.connections();
        domain::Owner::try_new(capacity)
    }

    pub fn prepare(
        self,
    ) -> Result<
        (Self, date::Clock, settings::Config),
        core::BranchError<prepare::Error, errors::Claim>,
    > {
        let clock = date::Clock::new()
            .map_err(|cause| core::BranchError::First(prepare::Error::Date(cause)))?;
        let config = self.layout(&self).map_err(core::BranchError::Second)?;
        Ok((self, clock, config))
    }

    pub fn layout(
        &self,
        tree: &impl settings::Resource,
    ) -> Result<settings::Config, errors::Claim> {
        claim::Needs::from_tree(tree)?.resolve::<P>()
    }

    pub fn into_install<'w, 'd, W, R>(self, wire: R) -> Installation<'w, ListenerId, W, P, R, D>
    where
        W: wire::Spec,
        D: policies::Policy<'d, ListenerId>,
    {
        let config = self.listener;
        let timing = match self.deadline.timeout(config.head_timeout) {
            Some(timeout) => handler::Timing::Timeout(timeout),
            None => handler::Timing::Managed,
        };
        (
            Install::new(config.listener, wire)
                .with_bound(self.bound)
                .with_life(config.lifetime)
                .with_timing(timing),
            self.deadline,
        )
    }

    pub fn prepare_in<'w, 'd, W, R, B, K: Copy, M: exec::Mode>(
        self,
        wire: R,
        clock: &'w date::Clock,
        driver: &mut driver::Local<'d>,
    ) -> Preparation<'w, 'd, ListenerId, DateId, W, P, R, B, K, M, I, D>
    where
        ListenerId: 'd,
        W: wire::Spec + 'd,
        R: change::Prepare<'w, 'd, ListenerId, W>,
        B: data::raw::Payload<'d>,
        D: policies::Policy<'d, ListenerId>,
        I: input::Mode<W>,
    {
        let hash = HashState::new(driver, Domain::for_listener(ListenerId::ID.raw()));
        let (install, deadline) = self.into_install(wire);
        let listener = install.prepare(hash, driver)?;
        let date = interval::Interval::<DateId>::every_second(driver)?;
        Ok((
            Prepared {
                listener,
                clock,
                date,
                input: marker::PhantomData,
            },
            deadline,
        ))
    }
}

impl<ListenerId: Identity, DateId: Identity, P, D> Plan<ListenerId, DateId, P, receive::Coupled, D>
where
    P: settings::Profile + timing::Policy,
{
    pub fn gated_scoped(self) -> Plan<ListenerId, DateId, P, receive::Scoped<true>, D> {
        Plan {
            listener: self.listener,
            bound: self.bound,
            input: marker::PhantomData,
            deadline: self.deadline,
        }
    }
}

impl<ListenerId: Identity, DateId: Identity, P, I, D> settings::Resource
    for Plan<ListenerId, DateId, P, I, D>
where
    P: settings::Profile + timing::Policy,
    I: receive::Resources,
{
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        use dope::manifold::network::listener::topology::Layout;

        let needs =
            Layout::<ListenerId, I>::new(self.listener.listener.connections()).include_in(needs)?;
        interval::Component::<DateId>::every_second().include_in(needs)
    }
}
