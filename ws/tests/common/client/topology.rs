use dope::core::dope_sys::io::reactor::event;
use std::{net, time};

use dope::core::driver::settings;
use dope::core::driver::settings::{claim, demands, errors};
use dope::core::driver::{life::creation::Cause, route::KeyTag};
use dope::core::executor::{
    Build as _,
    session::{self, Session},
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
use dope_test::harness::GUARD;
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

    pub fn enter<H, M, R, Report: event::Report<Event = crate::common::Reported>>(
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
                Report,
            >,
        ) -> R,
        policy: &mut Report,
        finish: impl for<'cause> FnOnce(
            Result<Result<Result<R, session::Error<R>>, Error>, Cause<'cause, &'cause alloc::Error>>,
        ) -> R,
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
        Ok(().run(
            layout,
            port,
            (handler, run, address, backoff),
            policy,
            |(handler, run, address, backoff), storage, core| {
                let port = storage.pinned().get_ref();
                let hash =
                    HashState::new(&core.driver(), health::Domain::DEFAULT);
                let set = service::Snapshot::from_one(
                    service::Revision::new(1),
                    service::Endpoint::new(address, address),
                );
                let plan = port
                    .plan(backoff.0, backoff.1)
                    .map_err(Error::Plan)?;
                let logic = Logic::<_, M>::new(port, handler);
                let wire = wire::Identity;
                let pool = plan.bind(wire, hash)
                    .watch::<_, _, _, _, sync::Preserve, _, env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>, 16>(
                        ingress::Plan::none(), failures::Root, logic,
                        set, port.demand(), &mut core.driver(),
                    ).map_err(Error::Build)?;
                Ok(Session::run_for(core, pool, GUARD, run))
            },
            finish,
        ))
    }
}
