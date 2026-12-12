use std::{marker, net::SocketAddr, time};

use dope::core::driver::route::Identity;
use dope::core::driver::route::table::conn;
use dope::core::driver::settings;
use dope::manifold::app::receive;
use dope::manifold::network::listener::{config, handler, native};
use dope::manifold::timing;
use dope::net::tcp;
use sark_core::life::session;

use crate::server::{deadline::policies, run::Plan};

type Profile<P, ID, N> = marker::PhantomData<(P, ID, fn() -> N)>;

/// HTTP/1 listener settings independent of the selected wire.
#[must_use]
pub struct Config<ListenerId: Identity, P, N = native::Fixed> {
    pub(in crate::server) listener: config::Prepared<tcp::Tcp>,
    pub(in crate::server) head_timeout: time::Duration,
    pub(in crate::server) lifetime: handler::Lifetime,
    profile: Profile<P, ListenerId, N>,
}

impl<ListenerId: Identity, P, N: native::Policy> Config<ListenerId, P, N>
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
        Self::new(config::Prepared::tcp(bind, capacity), head)
    }

    /// Overrides the profile's connection age with a validated maximum age and drain window.
    pub fn with_age(mut self, config: session::Config) -> Self {
        self.lifetime = handler::Lifetime::graceful(config.age(), config.drain());
        self
    }

    /// Uses the configured window for the complete request input, without renewal on progress.
    pub fn plan<DateId: Identity>(
        self,
    ) -> Plan<
        ListenerId,
        DateId,
        P,
        receive::Delivery<receive::Borrowed, false, true>,
        policies::Input,
        N,
    > {
        Plan::new(self, policies::Input)
    }
}

impl<ListenerId: Identity, P, N> Clone for Config<ListenerId, P, N> {
    fn clone(&self) -> Self {
        Self {
            listener: self.listener,
            head_timeout: self.head_timeout,
            lifetime: self.lifetime,
            profile: marker::PhantomData,
        }
    }
}
