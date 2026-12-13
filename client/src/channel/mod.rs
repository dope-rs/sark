//! Scoped fixed-client channel construction.

pub mod dynamic;
mod protocol;
pub(crate) use protocol::{Exchange, Protocol};

use std::{cell::Cell, marker::PhantomData, mem::MaybeUninit, num, time};

use dope::core::client;
use dope::core::driver;
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::settings;
use dope::core::driver::settings::{claim, errors};
use dope::manifold::app::creation;
use dope::manifold::client::{conn, conn::open::Exhaustion, port, session};
use dope::manifold::network::client::topology::plan;
use dope::manifold::network::conn::egress::metadata::arena;
use dope::manifold::network::wire;
use dope::manifold::network::wire::{failure, terminal};
use dope::manifold::service::bindings::failures::{end, start};
use dope::net::link::egress;
use dope_fiber::reply::recv::groups;
use o3::{
    base::cell::region,
    buffer::{resident, segments},
    depot::arena::pool::{recycle::Store, shared::Resident},
    mem::slot,
};
use session::ingress;

use crate::{
    config::{self, report},
    exchange::Handle,
    exchange::{net, request},
    session::{Connector, open},
};

#[repr(transparent)]
#[derive(Clone, Copy)]
struct Target(num::NonZero<usize>);

/// Separates fixed-client response storage from its physical connection target.
/// One physical connection is the default, independent of response-lane count.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Topology {
    lanes: usize,
    target: usize,
    timers: usize,
}

impl Topology {
    pub const fn new(lanes: usize, timers: usize) -> Self {
        Self {
            lanes,
            target: 1,
            timers,
        }
    }

    pub const fn with_target(mut self, target: usize) -> Self {
        self.target = target;
        self
    }
}

impl Target {
    fn try_new(target: usize, lanes: usize) -> Result<Self, config::Error> {
        num::NonZero::new(target)
            .filter(|count| count.get() <= lanes)
            .map(Self)
            .ok_or(config::Error::ConnectorConnections {
                connections: target,
                response_lanes: lanes,
            })
    }

    fn plan<ID: Identity>(
        self,
        egress: egress::Config,
        base: time::Duration,
        max: time::Duration,
    ) -> Result<plan::Plan<ID, { u32::MAX as usize }>, config::Error> {
        let spec = plan::Spec::new(base, max).map_err(config::Error::ConnectorConfig)?;
        plan::Plan::new(self.0.get(), spec.with_egress(egress))
            .map_err(config::Error::ConnectorClaim)
    }
}

pub struct Port<
    'w,
    'd,
    ID: Identity = KeyTag<0>,
    W: wire::Spec + 'w = wire::Identity,
    F = report::Never,
    P: 'd = ((), ()),
> where
    F: report::Policy<terminal::Error<'w, W>>,
{
    pub(super) protocol: Protocol<'d, ID, PhantomData<P>, terminal::Error<'w, W>, F>,
    pub(super) exhausted: Cell<Option<Exhaustion>>,
    target: Target,
}

impl<'w, 'd, ID: Identity, W: wire::Spec + 'w, F, P: 'd> Port<'w, 'd, ID, W, F, P>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    /// Binds this channel's protocol storage without an open-failure sink.
    pub fn bind(&self) -> (ingress::Plan<ingress::Local>, Connector<'_, ID, Self>)
    where
        W: wire::Spec<OpenFailure = failure::Never>,
    {
        self.bind_with(open::Never)
    }

    /// Binds this channel's protocol storage to one exact open-failure sink.
    pub fn bind_with<'s, O>(
        &'s self,
        open: O,
    ) -> (ingress::Plan<ingress::Local>, Connector<'s, ID, Self, O>)
    where
        O: start::Sink<'w, 'd, W, ID>,
    {
        (self.protocol.ingress, Connector::bind(self, open))
    }

    pub fn capacity(&self) -> usize {
        self.protocol.io.capacity().count().get()
    }

    /// Exact retained-egress limit validated with the request pool plan.
    pub fn egress(&self) -> egress::Config {
        self.protocol.io.config()
    }

    /// Reconstructs the validated connector plan for custom installers that
    /// create discovery inside the driver's generative lifetime.
    pub fn plan(
        &self,
        base: time::Duration,
        max: time::Duration,
    ) -> Result<plan::Plan<ID, { u32::MAX as usize }>, config::Error> {
        self.target.plan::<ID>(self.egress(), base, max)
    }
}

impl<'w, 'd, ID: Identity, W, F, P: 'd> end::Sink<'w, 'd, W, ID, failure::Possible>
    for Port<'w, 'd, ID, W, F, P>
where
    W: wire::Spec<TerminalFailure = failure::Possible> + failure::Errors<failure::Terminal> + 'w,
    F: report::Policy<terminal::Error<'w, W>>,
{
    fn fail(
        &self,
        conn: conn::Id<'d, ID>,
        cause: terminal::Error<'w, W>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        self.protocol
            .transport
            .pool
            .failed(region, conn, report::Failure::Wire(cause));
    }
}

impl<'life, 'w: 'life, 'd: 'life, ID: Identity + 'life, W: wire::Spec + 'w, F: 'life, P: 'd>
    client::Provider<'d> for &'life Port<'w, 'd, ID, W, F, P>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    type Client<'app>
        = Handle<'app, 'd, Self, Port<'w, 'd, ID, W, F, P>>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: client::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (source, bound) = context.into_parts();
        Handle {
            port: *source.get_ref(),
            bound,
        }
    }
}

pub struct Plan<ID: Identity = KeyTag<0>, W: wire::Spec = wire::Identity, F = report::Never> {
    timers: usize,
    target: Target,
    plan: config::Plan,
    wire: crate::Covariant<(W, F, ID)>,
}

impl<ID: Identity, W: wire::Spec, F> Plan<ID, W, F>
where
    F: report::Class,
{
    pub fn new(config: config::Config, topology: Topology) -> Result<Self, config::Error> {
        let plan = config::Plan::from_config::<F>(config, topology.lanes, topology.target)?;
        let target = Target::try_new(topology.target, topology.lanes)?;
        Ok(Self {
            timers: topology.timers,
            target,
            plan,
            wire: PhantomData,
        })
    }

    pub fn plan(
        &self,
        base: time::Duration,
        max: time::Duration,
    ) -> Result<plan::Plan<ID, { u32::MAX as usize }>, config::Error> {
        self.target
            .plan::<ID>(self.plan.staging.retained(), base, max)
    }
}

impl<ID: Identity, W: wire::Spec, F> settings::Resource for Plan<ID, W, F> {
    type Domains = resident::Domain;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        Ok(needs)
    }
}

impl<ID: Identity, W: wire::Spec<TerminalFailure = failure::Never>> Plan<ID, W> {
    pub fn try_build<'p, 'w, 'd, P: 'd, N>(
        self,
        driver: &mut driver::Local<'d>,
        place: &'p mut MaybeUninit<Port<'w, 'd, ID, W, report::Never, P>>,
        seed: region::Seed<'d, P, N>,
        domain: &'d mut resident::Domain,
    ) -> Result<slot::Occupied<'p, Port<'w, 'd, ID, W, report::Never, P>>, creation::Error> {
        self.install(driver, slot::Vacant::new(place), seed, domain, ())
    }
}

impl<ID: Identity, W: wire::Spec> Plan<ID, W, report::Retain> {
    pub fn try_build<'p, 'r, 'w: 'r, 'd, P: 'd, N>(
        self,
        driver: &mut driver::Local<'d>,
        place: &'p mut MaybeUninit<Port<'w, 'd, ID, W, &'r report::Retain, P>>,
        seed: region::Seed<'d, P, N>,
        domain: &'d mut resident::Domain,
        reports: &'r mut Option<Store<Resident<terminal::Error<'w, W>>>>,
    ) -> Result<slot::Occupied<'p, Port<'w, 'd, ID, W, &'r report::Retain, P>>, creation::Error>
    {
        self.install(driver, slot::Vacant::new(place), seed, domain, reports)
    }
}

impl<ID: Identity, W: wire::Spec, F> Plan<ID, W, F> {
    fn install<'p, 'w, 'd, P: 'd, N, R>(
        self,
        driver: &mut driver::Local<'d>,
        place: slot::Vacant<'p, Port<'w, 'd, ID, W, R, P>>,
        seed: region::Seed<'d, P, N>,
        domain: &'d mut resident::Domain,
        reports: R::Storage,
    ) -> Result<slot::Occupied<'p, Port<'w, 'd, ID, W, R, P>>, creation::Error>
    where
        R: report::Policy<terminal::Error<'w, W>>,
    {
        let Self {
            timers,
            target,
            plan,
            wire: _,
        } = self;
        let config::Plan {
            codec,
            decode,
            ingress,
            staging,
            requests,
            transport: net,
        } = plan;
        let egress = arena::Store::try_lanes(staging.retained(), staging.capacity())
            .map_err(creation::Error::Allocation)?;
        let reports = R::try_pool(net.reports(), reports)?;
        let (lanes, seed) = seed.split();
        let (layout, rows) = groups::Scoped::plan(net.arena(), lanes);
        let replies = layout
            .try_arena(&driver.regions().1)
            .map_err(creation::Error::Allocation)?;
        let builder = &mut driver.storage();
        let segments = segments::raw::Header::try_new(config::Plan::SEGMENTS)
            .map_err(creation::Error::Allocation)?;
        let net = net::Transport::try_new(net, timers, reports, builder, replies, rows)?;
        let decode = decode.try_build(builder, seed, domain)?;
        let io =
            port::Port::try_new(egress, builder.region()).map_err(creation::Error::Allocation)?;
        let requests = request::Request::try_new(requests).map_err(creation::Error::Exhausted)?;
        Ok(place.insert(Port {
            protocol: Protocol {
                io,
                codec,
                ingress,
                transport: net,
                exchange: Exchange {
                    decode,
                    requests,
                    segments,
                    timer: builder.timer(),
                },
            },
            target,
            exhausted: Cell::new(None),
        }))
    }
}
