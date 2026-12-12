use std::{convert::Infallible, net, time};

use dope::core::driver::life::{creation::Cause, domain};
use dope::core::driver::result::Refused;
use dope::core::driver::route::KeyTag;
use dope::core::driver::settings;
use dope::core::driver::settings::{claim, demands, errors};
use dope::core::executor::{
    Build as _, Kind,
    session::{self, OBSERVE},
};

use dope::manifold::app::{creation, env};
use dope::manifold::client::conn::engine::Machine;
use dope::manifold::client::session::{
    Parser,
    codec::{self, staging},
    ingress,
};
use dope::manifold::client::{app, app::connect::Full, side};
use dope::manifold::network::client::topology::plan;
use dope::manifold::network::wire;
use dope::manifold::service::{bindings::failures, discover, health, sync};
use dope::manifold::{service, timing};
use dope::net::tcp;
use dope::runtime::random::HashState;
use dope_test::{harness::GUARD, reclaim::Events};
use o3::{alloc, buffer::storage::Shared};
use sark_ws::{
    client,
    client::{
        channel::{self, Factory},
        codec::Logic,
    },
};

const MAX_CONNECTIONS: usize = u32::MAX as usize;

const BACKOFF: (time::Duration, time::Duration) = (
    time::Duration::from_millis(200),
    time::Duration::from_secs(1),
);

/// Failure while constructing or running one WebSocket client.
#[derive(Debug)]
pub enum Error {
    Config(client::Error),
    Claim(errors::Claim),
    Plan(channel::PlanError),
    Build(creation::Error),
    Refused(Refused),
    Cleanup { primary: String, cleanup: String },
    Release { primary: String, cleanup: String },
    Domain(domain::Cause<alloc::Error>),
    Session(session::Error<Infallible>),
    Shutdown(session::Shutdown),
}

impl From<Cause<'_, &alloc::Error>> for Error {
    fn from(cause: Cause<'_, &alloc::Error>) -> Self {
        match cause {
            Cause::Create(Kind::Refused(error)) => Self::Refused(error.clone()),
            Cause::Create(Kind::Cleanup(primary, cleanup)) => Self::Cleanup {
                primary: format!("{primary:?}"),
                cleanup: format!("{cleanup:?}"),
            },
            Cause::Create(Kind::Release(primary, cleanup)) => Self::Release {
                primary: format!("{primary:?}"),
                cleanup: format!("{cleanup:?}"),
            },
            Cause::Domain(error) => Self::Domain(error.map_storage(Clone::clone)),
        }
    }
}

/// Fully specified WebSocket client test topology.
pub struct Plan {
    address: net::SocketAddr,
    config: client::Config,
    capacity: usize,
    waiters: usize,
    backoff: (time::Duration, time::Duration),
    receive: demands::Receive,
}

impl Plan {
    #[must_use]
    pub const fn new(
        addr: net::SocketAddr,
        config: client::Config,
        cap: usize,
        waits: usize,
    ) -> Self {
        Self {
            address: addr,
            config,
            capacity: cap,
            waiters: waits,
            backoff: BACKOFF,
            receive: demands::Receive::ZERO,
        }
    }

    #[must_use]
    pub const fn with_backoff(mut self, retry: (time::Duration, time::Duration)) -> Self {
        self.backoff = retry;
        self
    }

    #[must_use]
    pub fn with_receive(mut self, receive: settings::Receive) -> Self {
        self.receive = receive.into();
        self
    }

    pub fn enter<H, M, R>(
        self,
        handler: H,
        run: impl for<'app, 'env, 'life, 'd> FnOnce(
            &mut session::App<
                'app,
                'env,
                'd,
                Machine<
                    'd,
                    'd,
                    KeyTag<0>,
                    Logic<'life, 'd, H, M>,
                    service::Pool<
                        'd,
                        KeyTag<0>,
                        tcp::Tcp,
                        sync::Preserve,
                        net::SocketAddr,
                        16,
                        discover::Watched<channel::Demand<'life, 'd, net::SocketAddr>>,
                    >,
                    env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>,
                    side::Disabled,
                    failures::Root,
                >,
                Events,
            >,
        ) -> R,
        reports: &mut Events,
    ) -> Result<R, Error>
    where
        for<'life, 'd> Logic<'life, 'd, H, M>: Parser<
                'd,
                'd,
                wire::Identity,
                KeyTag<0>,
                Codec: codec::Codec<Staging = staging::Buffered>,
                Connect = Full,
                Send = Shared,
            > + app::Connected<'d, 'd, wire::Identity, KeyTag<0>>
            + app::Requests<'d, 'd, wire::Identity, KeyTag<0>>
            + app::Failed<'d, 'd, wire::Identity, KeyTag<0>>
            + app::Exhausted<'d, 'd, wire::Identity, KeyTag<0>>
            + Unpin,
    {
        let Self {
            address,
            config,
            capacity,
            waiters,
            backoff,
            receive,
        } = self;
        let port = Factory::<KeyTag<0>>::new(config, capacity, waiters).map_err(Error::Config)?;
        let connect =
            plan::Layout::<KeyTag<0>, MAX_CONNECTIONS>::new(capacity).map_err(Error::Claim)?;
        let layout = claim::Needs::from_tree(&(&port, &connect))
            .and_then(|needs| {
                needs.include(claim::Claim::new(settings::Routes::EMPTY).receive(receive))
            })
            .and_then(|needs| needs.resolve::<timing::Balanced>())
            .map_err(Error::Claim)?;
        let mut place = domain::Place::default();
        let native = ().try_build(layout, &mut place)
            .map_err(|cause| Error::from(Cause::Create(cause.kind())))?
            .try_run(
            port,
            (handler, run, address, backoff),
            |(handler, run, address, backoff), storage, core, domains, seed| {
                let (origin, leaf) = seed.split().1.split().1.rank::<0>().split();
                let port = storage.pinned().get_ref();
                let hash =
                    HashState::new(core.driver(), health::Domain::DEFAULT);
                let set = service::Snapshot::from_one(
                    service::Revision::new(1),
                    service::Endpoint::new(address, address),
                );
                let plan = port
                    .plan(backoff.0, backoff.1)
                    .map_err(Error::Plan)?;
                let logic = Logic::<_, M>::new(port, handler);
                let wire = wire::Identity;
                let pool = plan.bind(wire, hash, origin, leaf, domains)
                    .watch::<_, _, _, _, sync::Preserve, _, env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>, 16>(
                        ingress::Plan::none(), failures::Root, logic,
                        set, port.demand(), core.driver(),
                    ).map_err(Error::Build)?;
                Ok::<_, Error>(OBSERVE.run(core, pool, GUARD, run))
            },
            reports,
        ).map_err(|cause| Error::from(Cause::Domain(cause.cause().map_storage(|rejected| &rejected.cause))))?;
        let (value, shutdown) = native?.map_err(Error::Session)?;
        match shutdown {
            Some(error) => Err(Error::Shutdown(error)),
            None => Ok(value),
        }
    }
}
