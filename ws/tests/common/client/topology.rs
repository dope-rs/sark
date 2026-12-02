use std::{net, time};

use dope::core::driver::settings;
use dope::core::driver::settings::{claim, demands, errors};
use dope::core::driver::{life::creation, route::KeyTag};
use dope::core::executor::session;
use dope::manifold::app::env;
use dope::manifold::client::app;
use dope::manifold::client::session::{
    self as protocol,
    codec::{self, staging},
    ingress,
};
use dope::manifold::network::client::Engine;
use dope::manifold::network::client::topology::plan;
use dope::manifold::network::wire;
use dope::manifold::service::{bindings::failures, discover, health, sync};
use dope::manifold::{service, timing};
use dope::net::tcp;
use dope_test::harness::GUARD;
use o3::buffer::storage::Shared;
use sark_ws::{client, client::channel};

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

    pub fn enter<H, M, R, Report: dope::core::io::Report>(
        self,
        handler: H,
        run: impl for<'app, 'env, 'life, 'd> FnOnce(
            &mut session::App<
                'app,
                'env,
                'd,
                Engine<
                    'd,
                    'd,
                    KeyTag<0>,
                    client::Logic<'life, 'd, H, M>,
                    sync::Preserve,
                    net::SocketAddr,
                    env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>,
                    16,
                    discover::Watched<channel::Demand<'life, 'd, net::SocketAddr>>,
                    dope::manifold::client::side::Disabled,
                    failures::Root,
                >,
                Report,
            >,
        ) -> R,
        policy: &mut Report,
    ) -> Result<R, Error>
    where
        for<'life, 'd> client::Logic<'life, 'd, H, M>: protocol::Parser<
                'd,
                'd,
                wire::Identity,
                KeyTag<0>,
                Codec: codec::Codec<Staging = staging::Buffered>,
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
        let port = channel::Port::factory(config, capacity, waiters).map_err(Error::Config)?;
        let connector =
            plan::Layout::<KeyTag<0>, MAX_CONNECTIONS>::new(capacity).map_err(Error::Claim)?;
        let layout = claim::Needs::from_tree(&(&port, &connector))
            .and_then(|needs| {
                needs.include(claim::Claim::new(settings::Routes::EMPTY).receive(receive))
            })
            .and_then(|needs| needs.resolve::<timing::Balanced>())
            .map_err(Error::Claim)?;
        let result = creation::try_run(
            layout,
            port,
            (handler, run, address, backoff),
            |(handler, run, address, backoff), storage, core| {
                let port = storage.pinned().get_ref();
                let hash =
                    dope::runtime::random::HashState::new(&core.driver(), health::Domain::DEFAULT);
                let set = service::Snapshot::from_one(
                    service::Revision::new(1),
                    service::Endpoint::new(address, address),
                );
                let plan = port
                    .plan(backoff.0, backoff.1)
                    .expect("WebSocket connection plan");
                let logic = client::Logic::<_, M>::new(port, handler);
                let wire = wire::Identity;
                let pool = plan.bind(wire, hash)
                    .watch::<_, _, _, _, sync::Preserve, _, env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>, 16>(
                        ingress::Plan::none(), failures::Root, logic,
                        set, port.demand(), &mut core.driver(),
                    ).expect("WebSocket connector");
                let result = core.with_quiesce(pool, GUARD, run);
                result
                    .as_ref()
                    .map_err(session::Error::cause)
                    .expect("WebSocket session");
                result.ok().expect("checked WebSocket session")
            },
            policy,
        );
        result
            .as_ref()
            .map_err(creation::Error::cause)
            .expect("WebSocket native retirement");
        Ok(result.ok().expect("checked WebSocket native retirement"))
    }
}
