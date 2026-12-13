use core::marker::PhantomData;
use std::num::NonZero;

pub(super) mod tasks;

use dope::core::driver::{
    route::{Identity, table::conn},
    settings::{self, claim, errors},
};
use dope::manifold::app::{env, env::quota, receive};
use dope::manifold::network::listener::topology::{self, Layout};
use dope::manifold::network::listener::{config, handler};
use dope::manifold::network::wire::Spec;
use dope::manifold::timing;
use dope::net::{Listen, tcp::Tcp};
use tasks::Tasks;

use crate::{conn::config::Config, server};

type Network<T, W> = env::Bundle<T, W, timing::Throughput>;
type Install<'w, ID, T, W, B> = topology::Install<'w, ID, Network<T, W>, B>;

/// HTTP/2 listener inputs whose protocol is admitted before connections open.
///
/// A prepared listener cannot be retagged onto another driver route.
///
#[must_use = "an H2 plan must be completed into a topology component"]
pub struct Plan<ID: Identity, T: Listen<Prepared: quota::Family> = Tcp> {
    listener: config::Prepared<T>,
    connection: server::Plan,
    bound: Option<T::BoundListener>,
    lifetime: Option<handler::Lifetime>,
    route: PhantomData<fn() -> ID>,
}

impl<ID: Identity, T: Listen<Prepared: quota::Family>> Plan<ID, T> {
    pub fn new(
        listener: config::Prepared<T>,
        receive: settings::Receive,
        config: server::Config,
    ) -> Result<Self, server::ConfigError> {
        Ok(Self {
            listener,
            connection: server::Plan::new(config, receive)?,
            bound: None,
            lifetime: None,
            route: PhantomData,
        })
    }

    pub const fn connections(&self) -> conn::Capacity {
        self.listener.connections()
    }

    pub fn with_config(mut self, protocol: Config) -> Self {
        self.connection = self.connection.with_config(protocol);
        self
    }

    /// Selects per-connection stream storage before protocol admission.
    pub fn with_streams(mut self, streams: NonZero<usize>) -> Self {
        self.connection = self.connection.with_streams(streams);
        self
    }

    pub fn with_bound(mut self, listener: T::BoundListener) -> Self {
        self.bound = Some(listener);
        self
    }

    pub const fn with_life(mut self, lifetime: handler::Lifetime) -> Self {
        self.lifetime = Some(lifetime);
        self
    }

    /// Couples generated tasks to this exact listener and protocol plan.
    pub const fn tasks(self, limit: usize) -> Tasks<Self> {
        Tasks::new(self, limit)
    }

    #[doc(hidden)]
    pub fn into_install<'w, W: Spec, B>(self, wire: B) -> (Install<'w, ID, T, W, B>, server::Plan) {
        let Self {
            listener,
            connection: protocol,
            bound,
            lifetime,
            route: _,
        } = self;
        let install = topology::Install::select(listener, wire, bound);
        let install = match lifetime {
            Some(lifetime) => install.with_life(lifetime),
            None => install,
        };
        (install, protocol)
    }
}

pub(super) fn receive_claim(receive: settings::Receive) -> claim::Claim {
    claim::Claim::new(settings::Routes::EMPTY).receive(receive.into())
}

impl<ID: Identity, T: Listen<Prepared: quota::Family>> settings::Resource for Plan<ID, T> {
    type Domains =
        <Layout<ID, receive::Delivery<receive::Scoped, true, true>> as settings::Resource>::Domains;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        let needs = needs.include(receive_claim(self.connection.receive()))?;
        Layout::<ID, receive::Delivery<receive::Scoped, true, true>>::new(
            self.listener.connections(),
        )
        .include_in(needs)
    }
}
