use core::marker::PhantomData;
use std::{mem, num::NonZero, time};

use dope::core::driver::settings::errors;
use dope::core::driver::{route, storage};
use dope::manifold::client::port;
use dope::manifold::client::session::codec::staging;
use dope::manifold::client::session::ingress;
use dope::manifold::network::client::topology::plan::{Local, Plan, Spec, Standard};
use dope::manifold::network::conn::egress::metadata::arena;
use dope::manifold::service::health;
use dope::net::link::egress;
use errors::Claim;
use hold::limits;
use o3::{
    alloc,
    buffer::{hold, pool},
    depot::{capacity, queue::resident},
};
use port::error;
use sark_h2::conn::config::Validated;
use sark_http::field::metadata::block::Response;

use crate::{
    client::{
        config,
        manifold::{channel, conn},
        state::plan,
    },
    protocol::request::Scheme,
};

const MAX_CONNECTIONS: usize = u32::MAX as usize;
const DEFAULT_WRITE_CHUNK: usize = 16 * 1024;
const DEFAULT_EGRESS_ENTRIES: u32 = 1024;

#[derive(Debug)]
pub enum Error {
    InboundResidentCapacity(limits::Error),
    WaiterCapacity { capacity: usize },
    EgressResidentOverflow { request: usize, prefixes: usize },
    EgressResidentWidth { resident: usize },
    Staging(error::Plan),
    Retry(health::Error),
    Claim(Claim),
    Prefixes(alloc::Exhausted),
    Ingress(alloc::Error),
    Change(resident::Error),
    Sender(resident::Error),
    Completion(resident::Error),
    Allocation(alloc::Error),
}

const _: () = assert!(mem::size_of::<Error>() <= 5 * mem::size_of::<usize>());

impl From<alloc::Error> for Error {
    fn from(error: alloc::Error) -> Self {
        Self::Allocation(error)
    }
}

impl From<Claim> for Error {
    fn from(error: Claim) -> Self {
        Self::Claim(error)
    }
}

pub struct Settings<ID: route::Identity = route::KeyTag<0>> {
    protocol: plan::Plan,
    prefixes: pool::Layout,
    inbound: limits::Bound,
    waiters: NonZero<usize>,
    staging: port::Plan<()>,
    route: PhantomData<fn() -> ID>,
}

impl<ID: route::Identity> Settings<ID> {
    /// Selects the origin scheme for every connection, including reconnects.
    pub const fn with_scheme(mut self, scheme: Scheme) -> Self {
        self.protocol.scheme = scheme;
        self
    }

    pub fn try_new(
        carrier: Validated<Response>,
        limits: config::Limits,
        waiters: usize,
    ) -> Result<Self, Error> {
        let protocol = plan::Plan::new(limits, carrier);
        let policy = sark_h2::INGRESS_RETENTION;
        let inbound = policy
            .try_limit(limits.input_max())
            .and_then(|payload| payload.try_add(policy.try_limit(carrier.input_cap())?.bytes()))
            .map_err(Error::InboundResidentCapacity)?;
        let waiters = NonZero::new(waiters).ok_or(Error::WaiterCapacity { capacity: waiters })?;
        const {
            assert!(
                DEFAULT_WRITE_CHUNK >= sark_h2::conn::event::MIN_RETAINED_WRITE_PREFIX_CAPACITY
            );
        }
        let prefixes =
            pool::Layout::constant::<{ DEFAULT_EGRESS_ENTRIES as usize }, DEFAULT_WRITE_CHUNK>();
        let request = limits.request_max();
        let bytes = prefixes.bytes();
        let resident = request
            .checked_add(bytes)
            .ok_or(Error::EgressResidentOverflow {
                request,
                prefixes: bytes,
            })?;
        if resident > u32::MAX as usize {
            return Err(Error::EgressResidentWidth { resident });
        }
        let retained = egress::Config::shared(egress::Credit::new(
            egress::Entries::new(DEFAULT_EGRESS_ENTRIES),
            egress::Resident::new(resident as u32),
        ));
        let staging = port::Plan::new(1, retained).map_err(Error::Staging)?;
        Ok(Self {
            protocol,
            prefixes,
            inbound,
            waiters,
            route: PhantomData,
            staging,
        })
    }

    pub fn try_plan(
        &self,
        base: time::Duration,
        max: time::Duration,
    ) -> Result<Plan<ID, MAX_CONNECTIONS, Standard, Local<staging::Direct>>, Error> {
        Ok(Plan::new(
            1,
            Spec::new(base, max)
                .map_err(Error::Retry)?
                .with_egress(self.staging.retained()),
        )?)
    }
}

impl<ID: route::Identity> storage::Plan for Settings<ID> {
    type Output<'p, 'd>
        = channel::Port<'d, ID>
    where
        Self: 'd,
        'd: 'p;
}

impl<ID: route::Identity> storage::Create for Settings<ID> {
    type Error = Error;

    fn try_build<'p, 'd>(
        self,
        builder: storage::Context<'_, 'd>,
    ) -> Result<Self::Output<'p, 'd>, Self::Error>
    where
        Self: 'd,
        'd: 'p,
    {
        let backing = arena::Store::try_lanes(self.staging.retained(), self.staging.capacity())?;
        let receive = builder.receive().buffer_len().into_nonzero().get() as usize;
        let policy = sark_h2::INGRESS_RETENTION;
        let receive = policy
            .try_limit(receive)
            .map_err(Error::InboundResidentCapacity)?;
        let retained = self
            .inbound
            .try_add(receive.bytes())
            .map_err(Error::InboundResidentCapacity)?;
        let state = conn::State::new(self.protocol, self.prefixes)?;
        Ok(channel::Port {
            ingress: ingress::Plan::local(
                ingress::Bytes::from_limit(retained),
                capacity::Count::EMPTY,
            ),
            io: port::Port::try_new(backing, builder.region())?,
            shared: channel::Shared::try_new(
                self.waiters,
                state,
                builder.driver(),
                builder.state(),
            )?,
        })
    }
}
