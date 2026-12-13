//! Bounded, driver-owned HTTP origins discovered at request time.

use dope::manifold::network::client::topology::plan::Layout;
use std::{mem, num};

use crate::conn::connect;
use dope::core::client::provider::Bind;
use dope::core::driver;
use dope::core::driver::result::SubmitError;
use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::route::{Identity, KeyTag, lease};
use dope::core::driver::schedule::ready::wake::queue;
use dope::core::driver::settings;
use dope::core::driver::settings::{claim, errors};
use dope::manifold;
use dope::manifold::app::{creation, env};
use dope::manifold::client::attempt::queue::mailbox;
use dope::manifold::client::conn::engine;
use dope::manifold::client::conn::open::Exhaustion;
use dope::manifold::client::{app, attempt, close, conn, port, session::codec::staging, side};
use dope::manifold::network::conn::egress::metadata::arena;
use dope::manifold::network::wire;
use dope::manifold::service::bindings::failures;
use dope::manifold::timing;
use dope::net::tcp;
use dope_fiber::reply::recv::groups;
use o3::{
    alloc,
    base::cell::region,
    buffer::{resident, segments},
    depot::{self, queue::tagged},
    mem::slot,
};

use crate::{
    channel::{Exchange, Protocol},
    config::{self, report},
    exchange::{
        net::{self, PoolTag, pools, reuse},
        request,
    },
    session::{Connector, open, route},
};

pub mod origin;

pub enum Outcome<'d, ID: Identity> {
    Connected(conn::Id<'d, ID>),
    Failed(Failure),
}

const _: () = {
    let size = mem::size_of::<Outcome<'_, KeyTag<0>>>();
    if mem::size_of::<SubmitError>() == 1 {
        assert!(size == mem::size_of::<[usize; 3]>());
    } else {
        assert!(size == mem::size_of::<attempt::ConnectFault>());
    }
};

pub enum Failure {
    Exhausted(Exhaustion),
    Activation(connect::Open),
    Attempt(attempt::ConnectFault),
}

impl<M> From<Failure> for connect::Error<M> {
    fn from(error: Failure) -> Self {
        match error {
            Failure::Exhausted(cause) => cause.into(),
            Failure::Activation(connect::Open::Transport(error)) => Self::Activation(error),
            Failure::Activation(connect::Open::Reply(error)) => Self::Reply(error),
            Failure::Attempt(error) => Self::Attempt(error),
        }
    }
}

pub struct Plan<ID: Identity = KeyTag<0>> {
    timers: usize,
    origins: num::NonZero<u32>,
    plan: config::Plan,
    layout: Layout<ID, { u32::MAX as usize }>,
}

#[derive(Debug)]
pub enum CreateError {
    Config(config::Error),
    OriginCapacity { actual: usize },
    Origins(depot::raw::BuildError),
    Queue(tagged::Error<num::NonZero<u32>, num::NonZero<u32>>),
    Requests(alloc::Exhausted),
    Claim(errors::Claim),
    Manifold(creation::Error),
}

impl From<config::Error> for CreateError {
    fn from(error: config::Error) -> Self {
        Self::Config(error)
    }
}

impl From<errors::Claim> for CreateError {
    fn from(error: errors::Claim) -> Self {
        Self::Claim(error)
    }
}

impl From<creation::Error> for CreateError {
    fn from(error: creation::Error) -> Self {
        Self::Manifold(error)
    }
}

impl From<manifold::ConfigError> for CreateError {
    fn from(error: manifold::ConfigError) -> Self {
        Self::Manifold(creation::Error::Config(error))
    }
}

impl From<alloc::Error> for CreateError {
    fn from(error: alloc::Error) -> Self {
        Self::Manifold(creation::Error::Allocation(error))
    }
}

type Mailbox<'d, ID, P, N> =
    mailbox::Domain<'d, tcp::Tcp, depot::raw::Published<'d, (P, N)>, Outcome<'d, ID>, ID>;
type Domains = (resident::Domain, resident::Domain);

pub struct Port<'d, ID: Identity = KeyTag<0>, P: 'd = ((), ()), N: 'd = ((),)> {
    limit: Capacity,
    pub(crate) protocol: Protocol<'d, ID, depot::raw::Published<'d, (P, N)>>,
    pub(crate) pending: Mailbox<'d, ID, P, N>,
}

impl<ID: Identity> settings::Resource for Plan<ID> {
    type Domains = (resident::Domain, Domains);

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.layout.include_in(needs)
    }
}

impl<ID: Identity> Plan<ID> {
    pub fn new(
        config: config::Config,
        capacity: usize,
        timers: usize,
        origins: usize,
    ) -> Result<Self, CreateError> {
        if origins == 0 || origins > u32::MAX as usize {
            return Err(CreateError::OriginCapacity { actual: origins });
        }
        let origins = num::NonZero::<u32>::MIN.saturating_add(origins as u32 - 1);
        let plan = config::Plan::from_config::<report::Never>(config, capacity, capacity)?;
        let layout = Layout::<ID, { u32::MAX as usize }>::new(capacity)?;
        Ok(Self {
            timers,
            origins,
            plan,
            layout,
        })
    }
}

impl<'d, ID: Identity, P: 'd, N: 'd> Port<'d, ID, P, N> {
    pub(crate) fn reclaim(&self, outcome: Outcome<'d, ID>) {
        if let Outcome::Connected(conn) = outcome {
            self.protocol.io.close(
                conn,
                close::Directive::reconnect(close::Reason::Local(close::LocalOrigin::Superseded)),
            );
        }
    }

    fn fail(
        &self,
        attempt: &attempt::Completion<'_, 'd, ID, &Mailbox<'d, ID, P, N>>,
        error: Failure,
    ) {
        if let Ok((origin, waiter)) = attempt.try_settle(Outcome::Failed(error)) {
            if let Some(waiter) = waiter {
                waiter.wake();
            }
            origin.wake(&self.protocol.transport.waiters);
        }
    }
    pub fn capacity(&self) -> usize {
        self.protocol.io.capacity().count().get()
    }
}

impl<'d, ID: Identity + 'd, P: 'd, N: 'd> Bind<'d, region::Seed<'d, ID::Path>>
    for Port<'d, ID, P, N>
{
    type Key = ID;
    type Domains = Domains;
    type Error = creation::Error;
    type Root<'s>
        = engine::Machine<
        'd,
        'd,
        engine::Bundle<
            ID,
            Connector<'s, ID, Self>,
            &'s Mailbox<'d, ID, P, N>,
            env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>,
        >,
    >
    where
        Self: 's,
        'd: 's;

    fn bind<'s>(
        &'s self,
        (seed, domains): (region::Seed<'d, ID::Path>, &'d mut Self::Domains),
        driver: &mut driver::Local<'d>,
    ) -> Result<Self::Root<'s>, Self::Error>
    where
        'd: 's,
    {
        let limit = self.limit;
        let app = Connector::bind(self, open::Never);
        let (origin, leaf) = seed.split();
        let (route, stage) = lease::Claim::new(leaf);
        let ingress = staging::Storage::try_new::<ID, _, _, _>(
            &self.protocol.codec,
            self.protocol.ingress,
            limit,
            origin,
            stage,
            domains,
        )?;
        engine::Machine::prepare(
            wire::Identity,
            (ingress, failures::Root, app),
            &self.pending,
            side::Disabled,
            (
                side::Capacities::standard(limit),
                self.protocol.io.config(),
                None,
            ),
            route,
            driver,
        )
    }
}

impl<'s, 'd: 's, ID: Identity + 's, P: 'd, N: 'd> route::Route<'s, 'd, ID> for Port<'d, ID, P, N> {
    type Receipt = &'s Mailbox<'d, ID, P, N>;

    fn can_wake(&self) -> bool {
        let source = &self.pending;
        (source.has_room() || source.is_exhausted()) && self.protocol.transport.waiters.has_active()
    }

    fn protocol(&self) -> &Protocol<'d, ID, Self::Tag> {
        &self.protocol
    }

    fn reject(
        &self,
        attempt: &attempt::Completion<'_, 'd, ID, Self::Receipt>,
        error: connect::Open,
    ) -> app::Admission {
        self.fail(attempt, Failure::Activation(error));
        app::Admission::Rejected(error.close())
    }

    fn try_connect(
        &self,
        attempt: attempt::Completion<'_, 'd, ID, Self::Receipt>,
        conn: conn::Id<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), route::Connect<'d, ID>> {
        let net = &self.protocol.transport;
        let reserve = match pools::Connection::reserve(&net.pool, conn, driver.region_token()) {
            Ok(reserve) => reserve,
            Err(error) => {
                self.fail(&attempt, Failure::Activation(error));
                return Err(route::Connect::Open(error));
            }
        };
        let (origin, waiter) = attempt
            .try_settle(Outcome::Connected(conn))
            .map_err(|(cause, outcome)| route::Connect::Mailbox(cause, outcome))?;
        reserve.connect(origin, reuse::Admission::Reserved);
        origin.wake(&net.waiters);
        net.waiters.wake_io();
        if let Some(waiter) = waiter {
            waiter.wake();
        }
        Ok(())
    }
}

impl<'s, 'w, 'd: 's + 'w, ID: Identity + 'd, O, W, P: 'd, N: 'd>
    app::Failed<'w, 'd, W, ID, &'s Mailbox<'d, ID, P, N>>
    for Connector<'s, ID, Port<'d, ID, P, N>, O>
where
    W: wire::Spec + 'd,
{
    fn failed(
        &mut self,
        attempt: attempt::Completion<'_, 'd, ID, &'s Mailbox<'d, ID, P, N>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.root.fail(&attempt, Failure::Attempt(cause));
    }
}

impl<'s, 'w, 'd: 's + 'w, ID: Identity + 'd, O, W, P: 'd, N: 'd>
    app::Exhausted<'w, 'd, W, ID, &'s Mailbox<'d, ID, P, N>>
    for Connector<'s, ID, Port<'d, ID, P, N>, O>
where
    W: wire::Spec + 'd,
{
    fn exhaust(
        &mut self,
        attempt: attempt::Completion<'_, 'd, ID, &'s Mailbox<'d, ID, P, N>>,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.root.fail(&attempt, Failure::Exhausted(cause));
    }
}

impl<ID: Identity> Plan<ID> {
    pub fn try_build<'p, 'd, P: 'd, N: 'd>(
        self,
        driver: &mut driver::Local<'d>,
        place: &'p mut mem::MaybeUninit<Port<'d, ID, P, N>>,
        seed: region::Seed<'d, P, N>,
        domain: &'d mut resident::Domain,
    ) -> Result<slot::Occupied<'p, Port<'d, ID, P, N>>, CreateError> {
        let config::Plan {
            codec,
            decode,
            ingress,
            staging,
            requests,
            transport: net,
        } = self.plan;
        let egress = arena::Store::try_lanes(staging.retained(), staging.capacity())?;
        let (lanes, branch) = seed.split();
        let (install, seed) = branch.split();
        let (wakes, plan) = depot::raw::Domain::new(self.origins, install);
        let (layout, rows) = groups::Scoped::plan(net.arena(), lanes);
        let rows = rows
            .try_heads(wakes.heads())
            .map_err(|cause| CreateError::Queue(cause.into()))?;
        let active = queue::Queue::try_new(driver.driver_ref(), self.timers, wakes)
            .map_err(creation::Error::Wake)?;
        let origins = origin::Registry::try_new(plan).map_err(CreateError::Origins)?;
        let replies = layout.try_arena(&driver.regions().1)?;
        let builder = &mut driver.storage();
        let segments = segments::raw::Header::try_new(config::Plan::SEGMENTS)?;
        let slots = staging.capacity().count();
        let decode = decode.try_build(builder, seed, domain)?;
        let io = port::Port::try_new(egress, builder.region())?;
        let pool = pools::Pool::try_new(origins, report::Never, builder.region(), replies, rows)?;
        let net = net::Transport::new(pool, active, [], net);
        let requests = request::Request::try_new(requests).map_err(CreateError::Requests)?;
        let pending = mailbox::Domain::try_new(slots)?;
        Ok(slot::Vacant::new(place).insert(Port {
            limit: self.layout.connections(),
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
            pending,
        }))
    }
}
