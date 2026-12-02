use std::marker;

use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::core::driver::settings;
use dope::core::driver::settings::{claim, errors};
use dope::core::io::socket::Listener;
use dope::manifold::app::{creation, env, receive};
use dope::manifold::network::connection::egress::exec;
use dope::manifold::network::connection::pool::change;
use dope::manifold::network::connection::pool::recv::input;
use dope::manifold::network::wire::domain;
use dope::manifold::network::{listener, wire};
use dope::manifold::timing;
use dope::manifold::timing::interval;
use dope::net::link::egress::data;
use dope::net::tcp;
use dope::runtime::random::HashState;
use dope::{core, net};
use sark_core::life::session;

use crate::server::{
    date,
    deadline::policies,
    listener::Config,
    run::{Prepared, prepare},
};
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
        let needs = claim::Needs::from_tree(&self).map_err(core::BranchError::Second)?;
        let config = needs
            .apply_to(self.config())
            .map_err(core::BranchError::Second)?;
        Ok((self, clock, config))
    }

    /// Materializes this server's resource profile before topology composition.
    pub const fn config(&self) -> settings::Config {
        settings::Config::for_profile::<P>()
    }

    pub fn into_install<'w, 'd, W, R>(
        self,
        wire: R,
    ) -> (
        listener::Install<'w, ListenerId, env::Bundle<tcp::Tcp, W, P>, R>,
        D,
    )
    where
        W: wire::Spec,
        D: policies::Policy<'d, ListenerId>,
    {
        let deadline = self.deadline;
        (
            self.listener.into_install(self.bound, wire, deadline),
            deadline,
        )
    }

    pub fn prepare_in<'w, 'd: 'w, W, R, B, K: Copy + 'd, M: exec::Mode>(
        self,
        wire: R,
        clock: &'w date::Clock,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        (
            Prepared<'w, 'd, ListenerId, DateId, env::Bundle<tcp::Tcp, W, P>, R, B, K, M, I>,
            D,
        ),
        creation::Error,
    >
    where
        ListenerId: 'd,
        W: wire::Spec + 'd,
        R: change::Prepare<'w, 'd, ListenerId, W>,
        B: data::raw::Payload<'d> + 'd,
        D: policies::Policy<'d, ListenerId>,
        I: input::Mode<W>,
    {
        let hash = HashState::new(driver, listener::Domain::for_listener(ListenerId::ID.raw()));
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
    pub fn scoped<const GATED: bool>(
        self,
    ) -> Plan<ListenerId, DateId, P, receive::Scoped<GATED>, D> {
        Plan {
            listener: self.listener,
            bound: self.bound,
            input: marker::PhantomData,
            deadline: self.deadline,
        }
    }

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
