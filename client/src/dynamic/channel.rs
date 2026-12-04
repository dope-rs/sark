use std::{marker::PhantomData, mem, num};

use crate::connect;
use dope::core::driver;
use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::schedule::ready::wake::queue;
use dope::core::driver::settings;
use dope::core::driver::settings::{claim, errors};
use dope::manifold;
use dope::manifold::app::creation;
use dope::manifold::client::attempt::queue::mailbox;
use dope::manifold::client::conn::engine;
use dope::manifold::client::{attempt, close, conn, port, session};
use dope::manifold::network::conn::egress::metadata::arena;
use dope::manifold::network::wire;
use dope::net::tcp;
use dope_fiber::reply;
use dynamic::origin;
use o3::{alloc, buffer::segments, depot::queue::tagged};
use session::ingress;

use crate::{
    config::{self, report},
    dynamic,
    exchange::{net, protocol::Protocol, request},
    session::{Connector, open},
};

pub enum Outcome<'d, ID: Identity> {
    Connected(conn::Id<'d, ID>),
    Failed(Failure),
}

const _: () =
    assert!(mem::size_of::<Outcome<'static, KeyTag<0>>>() == mem::size_of::<[usize; 3]>());

pub enum Failure {
    IdentityExhausted,
    Activation(net::Open),
    Attempt(attempt::ConnectFault),
}

impl<M> From<Failure> for connect::Error<M> {
    fn from(error: Failure) -> Self {
        match error {
            Failure::IdentityExhausted => Self::IdentityExhausted,
            Failure::Activation(net::Open::Transport(error)) => Self::Activation(error),
            Failure::Activation(net::Open::Reply(error)) => Self::Reply(error),
            Failure::Attempt(error) => Self::Attempt(error),
        }
    }
}

pub struct Plan<ID: Identity = KeyTag<0>> {
    timers: usize,
    origins: num::NonZero<u32>,
    plan: config::Plan,
    claim: claim::Claim,
    limit: Capacity,
    route: crate::Covariant<ID>,
}

#[derive(Debug)]
pub enum CreateError {
    Config(config::Error),
    OriginCapacity { actual: usize },
    Origins(origin::BuildError),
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

pub struct Port<'d, ID: Identity = KeyTag<0>> {
    limit: Capacity,
    pub(crate) protocol: Protocol<'d, ID, origin::Index<ID>>,
    pub(crate) origins: origin::Registry<ID>,
    pub(crate) pending: mailbox::Domain<'d, tcp::Tcp, origin::Index<ID>, Outcome<'d, ID>, ID>,
}

impl<ID: Identity> settings::Resource for Plan<ID> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        let needs = needs.include(self.claim)?;
        needs.include(claim::Claim::new(settings::Routes::EMPTY).domains(settings::Domain::ONE))
    }
}

impl<ID: Identity> Plan<ID> {
    pub fn new(
        config: config::Config,
        capacity: usize,
        timers: usize,
        origins: usize,
    ) -> Result<Self, CreateError> {
        use dope::manifold::network::client::topology::plan::Layout;

        if origins == 0 || origins > u32::MAX as usize {
            return Err(CreateError::OriginCapacity { actual: origins });
        }
        let origins = num::NonZero::<u32>::MIN.saturating_add(origins as u32 - 1);
        let plan = config::Plan::from_config::<report::Never>(config, capacity, capacity)?;
        let layout = Layout::<ID, { u32::MAX as usize }>::new(capacity)?;
        let claim = layout.claim()?;
        let limit = layout.connections();
        Ok(Self {
            timers,
            origins,
            plan,
            claim,
            limit,
            route: PhantomData,
        })
    }
}

impl<'d, ID: Identity> Port<'d, ID> {
    pub(crate) fn reclaim(&self, outcome: Outcome<'d, ID>) {
        if let Outcome::Connected(conn) = outcome {
            self.protocol.io.close(
                conn,
                close::Directive::reconnect(close::Reason::Local(close::LocalOrigin::Superseded)),
            );
        }
    }

    pub(crate) fn fail<'s>(
        &self,
        attempt: &attempt::Completion<
            '_,
            'd,
            ID,
            &'s mailbox::Domain<'d, tcp::Tcp, origin::Index<ID>, Outcome<'d, ID>, ID>,
        >,
        error: Failure,
    ) {
        if let Ok((origin, waiter)) = attempt.try_settle(Outcome::Failed(error)) {
            if let Some(waiter) = waiter {
                waiter.wake();
            }
            self.protocol.transport.waiters.wake(origin);
        }
    }
    pub fn capacity(&self) -> usize {
        self.protocol.io.capacity().count().get()
    }

    pub fn try_bind<'s>(
        &'s self,
        driver: &mut driver::Local<'d>,
    ) -> Result<dynamic::Connector<'s, 'd, ID>, creation::Error>
    where
        ID: 'd,
    {
        let limit = self.limit;
        let app = Connector::bind(self, open::Never);
        let ingress = session::codec::staging::Storage::try_new(
            &self.protocol.codec,
            self.protocol.ingress,
            limit,
            driver,
        )?;
        engine::Machine::prepare(
            wire::Identity,
            ingress,
            dope::manifold::service::bindings::failures::Root,
            app,
            &self.pending,
            dope::manifold::client::side::Disabled,
            dope::manifold::client::side::Capacities::standard(limit),
            self.protocol.io.config(),
            None,
            driver,
        )
    }
}

impl<ID: Identity> Plan<ID> {
    pub fn try_build<'d>(
        self,
        driver: &mut driver::Local<'d>,
    ) -> Result<Port<'d, ID>, CreateError> {
        let config::Plan {
            codec,
            decode,
            response_resident_capacity: resident,
            staging,
            requests,
            transport: net,
            response_segments: parts,
        } = self.plan;
        let egress = arena::Store::try_lanes(staging.retained(), staging.capacity())?;
        let ready = net::Tagged::try_new(net, self.origins, &driver.regions().0)
            .map_err(CreateError::Queue)?;
        let lanes = num::NonZero::<usize>::MIN.saturating_add(self.origins.get() as usize - 1);
        let active = queue::Queue::try_new(driver.driver_ref(), self.timers, lanes)
            .map_err(creation::Error::Wake)?;
        let origins = origin::Registry::try_new(self.origins).map_err(CreateError::Origins)?;
        let replies = reply::raw::Storage::try_new(net.arena(), driver.regions().0.proof())
            .and_then(reply::raw::Storage::try_arena)?;
        let builder = &mut driver.storage();
        let ingress = ingress::Plan::local(ingress::Bytes::new(resident), parts);
        let parts = segments::raw::Header::try_new(segments::Plan {
            segments: parts.get(),
            chains: parts.get() / 2,
        })?;
        let slots = staging.capacity().count();
        let decode = decode.try_build(builder)?;
        let io = port::Port::try_new(egress, builder.region())?;
        let pool = net::Pool::try_new(ready, report::Never, builder.region(), replies)?;
        let transport = net::Transport::new(pool, active, [], net);
        let requests = request::Request::try_new(requests).map_err(CreateError::Requests)?;
        let pending = mailbox::Domain::try_new(slots, builder)?;
        Ok(Port {
            limit: self.limit,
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
            origins,
            pending,
        })
    }
}
