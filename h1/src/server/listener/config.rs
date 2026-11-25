use std::{marker, net::SocketAddr, time};

use dope::core::driver::route::Identity;
use dope::core::driver::route::table::conn;
use dope::core::driver::settings;
use dope::core::io::socket;
use dope::core::io::socket::option::Switch;
use dope::manifold::app::env;
use dope::manifold::network::listener;
use dope::manifold::network::listener::{config, handler};
use dope::manifold::timing;
use dope::manifold::network::connection::pool::recv::input;
use dope::net::tcp;
use sark_core::life::session;

use crate::server::{deadline::policies, run::Plan};

/// HTTP/1 listener settings independent of the selected wire.
#[must_use]
pub struct Config<ListenerId: Identity, P> {
    pub(in crate::server) listener: config::Prepared<tcp::Tcp>,
    pub(super) head_timeout: time::Duration,
    lifetime: handler::Lifetime,
    pub(super) profile: marker::PhantomData<(P, ListenerId)>,
}

impl<ListenerId: Identity, P> Config<ListenerId, P>
where
    P: timing::Policy + settings::Profile,
{
    pub const fn new(listener: config::Prepared<tcp::Tcp>, head: time::Duration) -> Self {
        Self {
            listener,
            head_timeout: head,
            lifetime: handler::Lifetime::persistent(),
            profile: marker::PhantomData,
        }
    }

    /// Creates a TCP listener with one direct send per validated connection.
    /// Uses TCP_NODELAY, SO_REUSEPORT, backlog 1024, and the environment's per-IP default.
    /// Other socket and egress settings use defaults; use [`Self::new`] to customize.
    pub fn tcp(bind: SocketAddr, capacity: conn::Capacity, head: time::Duration) -> Self {
        Self::new(
            config::Prepared {
                bind,
                connections: capacity,
                per_ip: None,
                direct_flights: config::Flights::Exact(capacity.nonzero().get()),
                backlog: socket::Backlog::fixed::<1024>(),
                stream: tcp::StreamConfig {
                    no_delay: Some(Switch::On),
                    ..Default::default()
                },
                transport: tcp::Config::for_tcp(Some(socket::Reuse::Port), None),
                egress: Default::default(),
            },
            head,
        )
    }

    /// Overrides the profile's connection age with a validated maximum age and drain window.
    pub fn with_age(mut self, config: session::Config) -> Self {
        self.lifetime = handler::Lifetime::graceful(config.age(), config.drain());
        self
    }

    pub(in crate::server) fn into_install<'w, 'd, W: input::Execution, R>(
        self,
        bound: Option<socket::Listener>,
        wire: R,
        deadline: impl policies::Policy<'d, ListenerId>,
    ) -> listener::Install<'w, ListenerId, env::Bundle<tcp::Tcp, W, P>, R> {
        let timing = match deadline.timeout(self.head_timeout) {
            Some(timeout) => handler::Timing::timeout(timeout),
            None => handler::Timing::managed(),
        };
        listener::Install::new(self.listener, wire)
            .with_bound(bound)
            .with_life(self.lifetime)
            .with_timing(timing)
    }

    /// Uses the configured window for the complete request input, without renewal on progress.
    pub fn plan<DateId: Identity>(self) -> Plan<ListenerId, DateId, P> {
        Plan::new(self, policies::Input)
    }
}

impl<ListenerId: Identity, P> Clone for Config<ListenerId, P> {
    fn clone(&self) -> Self {
        Self {
            listener: self.listener,
            head_timeout: self.head_timeout,
            lifetime: self.lifetime,
            profile: marker::PhantomData,
        }
    }
}
