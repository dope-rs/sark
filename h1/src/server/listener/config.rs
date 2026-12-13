use std::{marker, net::SocketAddr, time};

use dope::core::driver::route::Identity;
use dope::core::driver::route::table::conn;
use dope::core::driver::settings;
use dope::manifold::app::{env::quota, receive};
use dope::manifold::network::listener::{config, handler, native};
use dope::manifold::timing;
use dope::net::{Listen, tcp::Tcp};
use sark_core::life::session;

use crate::server::{deadline::policies, run::Plan};

type Profile<P, ID, N> = marker::PhantomData<(P, ID, fn() -> N)>;

/// HTTP/1 listener settings independent of the selected wire.
#[must_use]
pub struct Config<
    ListenerId: Identity,
    P,
    N = native::Fixed,
    T: Listen<Prepared: quota::Family> = Tcp,
> {
    pub(in crate::server) listener: config::Prepared<T>,
    pub(in crate::server) head_timeout: time::Duration,
    pub(in crate::server) lifetime: handler::Lifetime,
    profile: Profile<P, ListenerId, N>,
}

impl<ListenerId: Identity, P, N: native::Policy> Config<ListenerId, P, N>
where
    P: timing::Policy + settings::Profile,
{
    /// Creates a TCP listener with one direct send per validated connection.
    /// Uses TCP_NODELAY, SO_REUSEPORT, backlog 1024, and the environment's per-IP default.
    /// Other socket and egress settings use defaults; use [`Self::new`] to customize.
    pub fn tcp(bind: SocketAddr, capacity: conn::Capacity, head: time::Duration) -> Self {
        Self::new(config::Prepared::tcp(bind, capacity), head)
    }
}

impl<ListenerId: Identity, P, N: native::Policy, T: Listen<Prepared: quota::Family>>
    Config<ListenerId, P, N, T>
where
    P: timing::Policy + settings::Profile,
{
    pub const fn new(listener: config::Prepared<T>, head: time::Duration) -> Self {
        Self {
            listener,
            head_timeout: head,
            lifetime: handler::Lifetime::persistent(),
            profile: marker::PhantomData,
        }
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
        T,
    > {
        Plan::new(self, policies::Input)
    }
}

impl<ListenerId: Identity, P, N, T: Listen<Prepared: quota::Family>> Clone
    for Config<ListenerId, P, N, T>
where
    config::Prepared<T>: Copy,
{
    fn clone(&self) -> Self {
        Self {
            listener: self.listener,
            head_timeout: self.head_timeout,
            lifetime: self.lifetime,
            profile: marker::PhantomData,
        }
    }
}
