use core::marker::PhantomData;
use std::time;

use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::settings::{claim, errors};
use dope::core::driver::{settings, storage};
use dope::core::executor::task::wait;
use dope::manifold::client::port;
use dope::manifold::network::client::topology::plan;
use dope::manifold::network::connection::egress::metadata::arena;
use dope::manifold::service::health;
use o3::{alloc, buffer::storage::Shared};

use crate::client::{
    self, Config,
    channel::{self, layout},
    headers, protocol,
};

pub struct Factory<ID: Identity = KeyTag<0>> {
    pub(super) codec: protocol::Codec,
    pub(super) staging: port::Plan<Shared>,
    pub(super) egress: dope::net::link::egress::Config,
    waiter_capacity: wait::Capacity,
    route: PhantomData<fn() -> ID>,
}

impl<ID: Identity> Factory<ID> {
    pub(super) fn new(config: Config, lanes: usize, waits: usize) -> Result<Self, client::Error> {
        headers::Request::validate(&config)?;
        let layout = layout::Layout::new(&config)?;
        let stage = layout.stage(lanes)?;
        let egress = layout.config(lanes, 1, headers::MAX_BYTES)?;
        let codec = protocol::Codec::try_new(config).map_err(client::Error::Staging)?;
        Ok(Self {
            codec,
            staging: stage,
            egress,
            waiter_capacity: wait::Capacity::new(waits),
            route: PhantomData,
        })
    }

    pub(super) fn spec(
        config: &Config,
        egress: dope::net::link::egress::Config,
        base: time::Duration,
        max: time::Duration,
    ) -> Result<plan::Spec, health::Error> {
        let spec = plan::Spec::new(base, max)?.with_egress(egress);
        Ok(match config.max_connection_age {
            Some(life) => spec.with_ttl(life),
            None => spec,
        })
    }
}

impl<ID: Identity> settings::Resource for Factory<ID> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        Ok(needs)
    }
}

impl<ID: Identity> storage::Plan for Factory<ID> {
    type Output<'p, 'd>
        = channel::Port<'d, ID>
    where
        Self: 'd,
        'd: 'p;
}

impl<ID: Identity> storage::Build for Factory<ID> {
    type Error = alloc::Error;
    type Store<'d>
        = ()
    where
        Self: 'd;
    type Owned<'d>
        = arena::Store<'d>
    where
        Self: 'd;

    fn try_store<'d>(&self) -> Result<(Self::Store<'d>, Self::Owned<'d>), Self::Error>
    where
        Self: 'd,
    {
        let owned = arena::Store::try_lanes(self.staging.retained(), self.staging.capacity())?;
        Ok(((), owned))
    }

    fn try_build<'p, 'd>(
        self,
        owned: Self::Owned<'d>,
        _: &'p mut Self::Store<'d>,
        store: storage::Context<'_, 'd>,
    ) -> Result<Self::Output<'p, 'd>, Self::Error>
    where
        Self: 'd,
        'd: 'p,
    {
        let io = port::Port::try_new(owned, store.region())?;
        Ok(channel::Port {
            codec: self.codec,
            egress: self.egress,
            shared: channel::SharedState::new(self.waiter_capacity, store.driver()),
            io,
        })
    }
}
