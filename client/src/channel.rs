//! Scoped fixed-client channel construction.

use std::{cell::Cell, marker, num, time};

use dope::core::driver;
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::settings;
use dope::core::driver::settings::{claim, errors};
use dope::manifold::app::creation;
use dope::manifold::client::{conn, port, session};
use dope::manifold::client::session::policy::{end, start};
use dope::manifold::network::client::topology::plan;
use dope::manifold::network::connection::egress::metadata::arena;
use dope::manifold::service::bindings::endpoint;
use dope::manifold::client::open as opening;
use dope::manifold::network::wire;
use dope::manifold::network::wire::{failure, terminal};
use dope::runtime::client;
use dope_fiber::reply;
use o3::{base::cell::region, buffer::segments};
use session::ingress;

use crate::{
    config::{self, report},
    session::{Connector, open},
    exchange::{net, protocol::Protocol, request},
    request::Handle,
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

    pub const fn lanes(self) -> usize {
        self.lanes
    }

    pub const fn target(self) -> usize {
        self.target
    }

    pub const fn timers(self) -> usize {
        self.timers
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
        egress: dope::net::link::egress::Config,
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
    F: 'w = report::Never,
> where
    F: report::Policy<terminal::Error<'w, W>>,
{
    pub(super) protocol: Protocol<'d, ID, (), terminal::Error<'w, W>, F>,
    pub(super) exhausted: Cell<Option<opening::Exhaustion>>,
    target: Target,
}

impl<'w, 'd, ID: Identity, W: wire::Spec + 'w, F: 'w>
    Port<'w, 'd, ID, W, F>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    /// Binds this channel's protocol storage without an open-failure sink.
    pub fn bind(&self) -> session::Setup<'d, Connector<'_, ID, Self>, ingress::Local>
    where
        W: wire::Spec<OpenFailure = failure::Never>,
    {
        self.bind_with(open::Never)
    }

    /// Binds this channel's protocol storage to one exact open-failure sink.
    pub fn bind_with<'s, O>(
        &'s self,
        open: O,
    ) -> session::Setup<'d, Connector<'s, ID, Self, O>, ingress::Local>
    where
        O: start::Sink<'w, 'd, W, ID>,
    {
        let session = Connector::bind(self, open);
        session::Setup::new(session, self.protocol.ingress)
    }
}

impl<'w, 'd, ID: Identity, W, F> end::Sink<'w, 'd, W, ID, failure::Possible>
    for Port<'w, 'd, ID, W, F>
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

impl<
    'life,
    'w: 'life,
    'd: 'life,
    ID: Identity + 'life,
    W: wire::Spec + 'w,
    F: 'w,
> endpoint::Provider<'life, 'd, ID, { u32::MAX as usize }>
    for Port<'w, 'd, ID, W, F>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    type Client<'app, B: ?Sized + 'app>
        = Handle<'app, 'w, 'd, B, ID, W, F>
    where
        'life: 'app,
        'd: 'app;

    fn provide<'app, B: ?Sized + 'app>(
        &'life self,
        bound: client::Bound<'app, 'd, B>,
    ) -> Self::Client<'app, B>
    where
        'life: 'app,
        'd: 'app,
    {
        Handle { port: self, bound }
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
            wire: marker::PhantomData,
        })
    }

    /// Exact number of physical connections requested by the connector plan.
    pub const fn target(&self) -> usize {
        self.target.0.get()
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
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        needs.include(claim::Claim::new(settings::Routes::EMPTY).domains(settings::Domain::ONE))
    }
}

impl<'w, 'd, ID: Identity, W: wire::Spec + 'w, F: 'w>
    Port<'w, 'd, ID, W, F>
where
    F: report::Policy<terminal::Error<'w, W>> + report::Class,
{
    pub fn capacity(&self) -> usize {
        self.protocol.io.capacity().count().get()
    }

    /// Exact retained-egress limit validated with the request pool plan.
    pub fn egress(&self) -> dope::net::link::egress::Config {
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

impl<ID: Identity, W: wire::Spec, F> Plan<ID, W, F> {
    pub fn try_build<'w, 'd>(
        self,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<Port<'w, 'd, ID, W, F>, creation::Error>
    where
        Self: 'w,
        W: 'w,
        F: report::Policy<terminal::Error<'w, W>> + report::Class + 'w,
    {
        let Self { timers, target, plan, wire: _ } = self;
        let config::Plan {
            codec,
            decode,
            response_resident_capacity: resident,
            staging,
            requests,
            transport: net,
            response_segments: parts,
        } = plan;
        let egress = arena::Store::try_lanes(staging.retained(), staging.capacity())
            .map_err(creation::Error::Allocation)?;
        let reports = F::try_pool(net.reports()).map_err(creation::Error::Allocation)?;
        let replies = reply::Storage::try_new(net.arena(), driver.regions().0.proof())
            .and_then(reply::Storage::try_arena)
            .map_err(creation::Error::Allocation)?;
        let builder = &mut driver.storage;
        let ingress = ingress::Plan::local(ingress::Bytes::new(resident), parts);
        let parts = segments::Pool::try_new(segments::Plan {
            segments: parts.get(),
            chains: parts.get() / 2,
        })
        .map_err(creation::Error::Allocation)?;
        let transport = net::Transport::try_new(net, timers, reports, builder, replies)?;
        let decode = decode.try_build(builder)?;
        let io = port::Port::try_new(egress, builder.region())
            .map_err(creation::Error::Allocation)?;
        let requests = request::Request::try_new(requests)
            .map_err(creation::Error::Exhausted)?;
        Ok(Port {
            protocol: Protocol {
                io,
                codec,
                decode,
                ingress,
                transport,
                requests,
                response_segments: parts,
                timer: builder.timer(),
            },
            target,
            exhausted: Cell::new(None),
        })
    }
}

impl<'s, 'w, 'd, ID: Identity, W: wire::Spec + 'w, F: 'w, O>
    client::Provider<'d> for Connector<'s, ID, Port<'w, 'd, ID, W, F>, O>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    type Client<'app>
        = Handle<'app, 'w, 'd, Self, ID, W, F>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: client::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (provider, bound) = context.into_parts();
        Handle {
            port: provider.get_ref().root,
            bound,
        }
    }
}
