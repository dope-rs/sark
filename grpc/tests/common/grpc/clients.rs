use std::{net, num::NonZero, pin, time};

use dope::core::driver;
use dope::core::driver::life::domain::Generation;
use dope::core::driver::route::KeyTag;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::{Resource as _, errors};
use dope::core::executor::session;
use dope::core::io::{self, socket};
use dope::core::topology::lending;
use dope::manifold::app::{creation, env, receive};
use dope::manifold::client::session::codec::staging;
use dope::manifold::network::client::Pool;
use dope::manifold::network::client::topology::plan;
use dope::manifold::network::{listener, wire};
use dope::manifold::service::sync;
use dope::manifold::{service, timing};
use dope::net::tcp;
use dope::runtime::random::HashState;
use dope_fiber::net::{read, server};
use dope_test::harness::GUARD;
use sark_grpc::{
    client::{
        config::Limits,
        manifold::{Driver, channel, settings},
    },
    protocol::section,
};
use sark_h2::{client, conn::config};

const MAX_CONNECTIONS: usize = u32::MAX as usize;
type Network = env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>;
type Setup = plan::Plan<KeyTag<0>, MAX_CONNECTIONS, plan::Standard, plan::Local<staging::Direct>>;
type Provider<'life, 'd> = &'life channel::Port<'d>;
type Owner<'life, 'd> = Pool<
    'life,
    'd,
    KeyTag<0>,
    MAX_CONNECTIONS,
    Driver<'life, 'd, KeyTag<0>>,
    sync::Preserve,
    net::SocketAddr,
    Network,
>;
type Peer<'watch, 'port, 'w, 'd> = server::Listener<
    'watch,
    'port,
    'w,
    'd,
    KeyTag<1>,
    tcp::Tcp,
    wire::Identity,
    for<'a> fn(wire::open::Error<'a, wire::Identity>),
>;

pub struct Shutdown;

impl io::Report for Shutdown {
    fn report(&mut self, event: io::Reclaimed) {
        assert!(
            matches!(event, io::Reclaimed::Shutdown),
            "unexpected client retirement: {event:?}"
        );
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
pub struct Root<A, B> {
    #[pin]
    #[app]
    grpc: A,
    #[pin]
    #[app]
    peer: B,
}

impl<'d, A: lending::Root<'d>, B> lending::Root<'d> for Root<A, B> {
    type Provider = A::Provider;

    fn provider(self: pin::Pin<&Self>) -> pin::Pin<&Self::Provider> {
        lending::Root::provider(self.project_ref().grpc)
    }
}

#[derive(Debug)]
pub enum Failure {
    Carrier(config::Error),
    Settings(settings::Error),
    Claim(errors::Claim),
    Receive(read::Capacity),
}

pub struct Plan {
    storage: settings::Settings,
    setup: Setup,
    peers: service::Snapshot<service::Endpoint<net::SocketAddr, net::SocketAddr>>,
}

impl Plan {
    pub fn new(address: net::SocketAddr, limits: Limits, capacity: usize) -> Result<Self, Failure> {
        Self::with_waiters(address, limits, capacity, 1)
    }

    pub fn with_waiters(
        address: net::SocketAddr,
        limits: Limits,
        capacity: usize,
        waiters: usize,
    ) -> Result<Self, Failure> {
        let carrier = client::Plan::<section::Plan>::new(capacity).map_err(Failure::Carrier)?;
        let storage =
            settings::Settings::try_new(carrier, limits, waiters).map_err(Failure::Settings)?;
        let peers = service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(address, address),
        );
        let setup = storage
            .try_connector(
                time::Duration::from_millis(200),
                time::Duration::from_secs(1),
            )
            .map_err(Failure::Settings)?;
        Ok(Self {
            storage,
            setup,
            peers,
        })
    }

    pub fn enter<R, Report: io::Report>(
        self,
        run: impl for<'app, 'client, 'env, 'life, 'd> FnOnce(
            &mut session::App<'app, 'env, 'd, Owner<'life, 'd>, Report>,
            channel::Handle<'client, 'life, 'd, Provider<'life, 'd>>,
        ) -> R,
        policy: &mut Report,
    ) -> Result<R, Failure> {
        let Self {
            storage,
            setup,
            peers,
        } = self;
        let layout = Needs::from_tree(&setup)
            .and_then(|needs| needs.resolve::<timing::Balanced>())
            .map_err(Failure::Claim)?;
        let generation = Generation::new(match driver::life::creation::try_driver(layout) {
            Ok(driver) => driver,
            Err(cause) => Err(cause.kind()).expect("gRPC driver"),
        });
        let outcome = generation.try_run(
            storage,
            (setup, peers, run),
            |(setup, peers, run), storage, core| {
                let port = storage.pinned().get_ref();
                let root = port.try_bind::<Network, _, _>(
                    setup,
                    peers,
                    wire::Identity,
                    service::bindings::failures::Root,
                    &mut core.driver(),
                )?;
                Ok::<_, creation::Error>(core.with_quiesce(root, GUARD, |app| {
                    let handle = app.provide(std::pin::Pin::new(&port));
                    run(app, handle)
                }))
            },
            policy,
        );
        let result = outcome
            .as_ref()
            .map_err(|cause| cause.cause().map_storage(|rejected| &rejected.cause))
            .expect("gRPC storage and native retirement");
        let result = result.as_ref().expect("gRPC construction");
        result
            .as_ref()
            .map_err(|cause| cause.cause())
            .expect("gRPC session");
        Ok(outcome
            .ok()
            .and_then(Result::ok)
            .and_then(Result::ok)
            .expect("checked native completion"))
    }

    pub fn enter_peer<R, Report: io::Report>(
        self,
        bound: socket::Listener,
        run: impl for<'app, 'client, 'env, 'life, 'd, 'watch, 'port, 'w, 'handle> FnOnce(
            &mut session::App<
                'app,
                'env,
                'd,
                Root<Owner<'life, 'd>, Peer<'watch, 'port, 'w, 'd>>,
                Report,
            >,
            channel::Handle<'client, 'life, 'd, Provider<'life, 'd>>,
            server::Handle<'handle, 'w, 'd, wire::Identity, KeyTag<1>>,
        ) -> R,
        policy: &mut Report,
    ) -> Result<R, Failure> {
        let capacity = driver::route::table::conn::Capacity::fixed::<1>();
        let peer = server::Plan::<wire::Identity, KeyTag<1>>::new(capacity, wire::Identity)
            .with_receive(read::Config {
                slots: NonZero::<u32>::MIN.saturating_add(3),
                chunks: NonZero::<u32>::MIN.saturating_add(3),
                bytes: NonZero::<u32>::MIN.saturating_add((64 << 10) - 1),
            })
            .map_err(Failure::Receive)?;
        let Self {
            storage,
            setup,
            peers,
        } = self;
        let needs = Needs::from_tree(&setup).map_err(Failure::Claim)?;
        let layout = listener::topology::Layout::<KeyTag<1>, receive::Owned>::new(capacity)
            .include_in(needs)
            .and_then(|needs| {
                needs.apply_to(
                    driver::settings::Config::for_profile::<timing::Balanced>()
                        .with_receive(driver::settings::Receive::fixed::<4, { 16 << 10 }>()),
                )
            })
            .map_err(Failure::Claim)?;
        let generation = Generation::new(match driver::life::creation::try_driver(layout) {
            Ok(driver) => driver,
            Err(cause) => Err(cause.kind()).expect("gRPC driver"),
        });
        let outcome = generation.try_run(
            storage,
            (setup, peers, peer, bound, run),
            |(setup, peers, peer, bound, run), storage, core| {
                let peer_port = peer
                    .try_build(core.driver().storage())
                    .map_err(creation::Error::Allocation)?;
                let port = storage.pinned().get_ref();
                let root = port.try_bind::<Network, _, _>(
                    setup,
                    peers,
                    wire::Identity,
                    service::bindings::failures::Root,
                    &mut core.driver(),
                )?;
                let hash = HashState::new(&core.driver(), listener::Domain::for_listener(1));
                let watch = listener::Watch::new();
                let native = server::Listener::<KeyTag<1>, tcp::Tcp, wire::Identity, _>::adopt(
                    &peer_port,
                    server::Config {
                        direct_flights: Default::default(),
                        bind: bound.local_addr(),
                        backlog: socket::Backlog::fixed::<1>(),
                        stream: Default::default(),
                        transport: Default::default(),
                        egress: Default::default(),
                        bound,
                        wire: wire::Identity,
                    },
                    (|cause| cause.eliminate()) as fn(wire::open::Error<'_, wire::Identity>),
                    hash,
                    &watch,
                    &mut core.driver(),
                )?;
                let peer = native.handle();
                Ok::<_, creation::Error>(core.with_quiesce(
                    Root {
                        grpc: root,
                        peer: native,
                    },
                    GUARD,
                    |app| {
                        let client = app.provide(std::pin::Pin::new(&port));
                        run(app, client, peer)
                    },
                ))
            },
            policy,
        );
        let result = outcome
            .as_ref()
            .map_err(|cause| cause.cause().map_storage(|rejected| &rejected.cause))
            .expect("gRPC storage and native retirement");
        let result = result.as_ref().expect("gRPC construction");
        result
            .as_ref()
            .map_err(|cause| cause.cause())
            .expect("gRPC session");
        Ok(outcome
            .ok()
            .and_then(Result::ok)
            .and_then(Result::ok)
            .expect("checked native completion"))
    }
}
