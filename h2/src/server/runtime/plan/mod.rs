use core::marker::PhantomData;
use std::num::NonZero;

use dope::core::{
    driver::{
        route::Identity,
        settings::{claim, errors},
    },
    io::socket::Listener,
};
pub(super) mod tasks;

use dope::core::driver::route::table::conn;
use dope::core::driver::settings;
use dope::manifold::app::{env, receive};
use dope::manifold::network::listener;
use dope::manifold::network::listener::topology::Layout;
use dope::manifold::network::listener::{config, handler};
use dope::manifold::network::wire::Spec;
use dope::manifold::timing;
use dope::net::tcp;
use tasks::Tasks;

use crate::{conn::config::Config, server};

type Network<W> = env::Bundle<tcp::Tcp, W, timing::Throughput>;
type Install<'w, ID, W, B> = listener::Install<'w, ID, Network<W>, B>;

/// HTTP/2 listener inputs whose protocol is admitted before connections open.
///
/// A prepared listener cannot be retagged onto another driver route.
///
#[must_use = "an H2 plan must be completed into a topology component"]
pub struct Plan<ID: Identity> {
    pub(in crate::server) listener: config::Prepared<tcp::Tcp>,
    connection: server::Plan,
    bound: Option<Listener>,
    lifetime: Option<handler::Lifetime>,
    route: PhantomData<fn() -> ID>,
}

impl<ID: Identity> Plan<ID> {
    pub fn new(
        listener: config::Prepared<tcp::Tcp>,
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

    pub fn with_bound(mut self, listener: Listener) -> Self {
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
    pub fn into_install<'w, W: Spec, B>(self, wire: B) -> (Install<'w, ID, W, B>, server::Plan) {
        let Self {
            listener,
            connection: protocol,
            bound,
            lifetime,
            route: _,
        } = self;
        let install = listener::Install::new(listener, wire).with_bound(bound);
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

impl<ID: Identity> settings::Resource for Plan<ID> {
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
