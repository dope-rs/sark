use std::{net, num::NonZero, pin, time};

use dope::core::driver;
use dope::core::driver::life::{domain as generation};
use dope::core::driver::route::KeyTag;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::{errors, Resource as _};
use dope::core::io::{self, socket};
use dope::manifold::app::{creation, env, receive};
use dope::manifold::client::session::codec::staging;
use dope::manifold::network::client::Pool;
use dope::manifold::network::client::topology::plan;
use dope::manifold::network::{listener, wire};
use dope::manifold::{service, timing};
use dope::manifold::service::{bindings, sync};
use dope::net::tcp;
use dope::core::executor::session;
use dope::runtime::random::HashState;
use dope::core::topology::lending;
use dope_fiber::net::{read, server};
use dope_test::{harness::GUARD, scope};
use sark_grpc::{
    client::{config::Limits, manifold::{Driver, channel, settings}},
    protocol::section,
};
use sark_h2::{client, conn::config};

const MAX_CONNECTIONS: usize = u32::MAX as usize;
type Network = env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>;
type Setup = plan::Plan<
    KeyTag<0>, MAX_CONNECTIONS, plan::Standard, plan::Local<staging::Direct>,
>;
type Provider<'life, 'd> = &'life channel::Port<'d>;
type Owner<'life, 'd> = Pool<
    'd, 'd, KeyTag<0>, MAX_CONNECTIONS,
    bindings::Bound<'life, 'd, channel::Port<'d>, Driver, KeyTag<0>, MAX_CONNECTIONS>,
    sync::Preserve, net::SocketAddr, Network,
>;
type Peer<'watch, 'port, 'w, 'd> = server::Listener<
    'watch, 'port, 'w, 'd, KeyTag<1>, tcp::Tcp, wire::Identity,
    for<'a> fn(wire::open::Error<'a, wire::Identity>),
>;

pub struct Shutdown;

impl io::Report for Shutdown {
    fn report(&mut self, event: io::Reclaimed) {
        assert!(matches!(event, io::Reclaimed::Shutdown),
            "unexpected client retirement: {event:?}");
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

fn finish<'r, R, I>(
    result: Result<
        lending::Result<'r, creation::Error, R>,
        scope::Error<
            '_, lending::Result<'r, creation::Error, R>,
            generation::Rejected<settings::Error, I>,
        >,
    >,
    terminal: fn(&dyn std::fmt::Debug) -> !,
) -> R {
    let result = match result {
        Ok(result) => result,
        Err(scope::Error::Create(cause)) => terminal(&("gRPC driver", cause.kind())),
        Err(scope::Error::Close(cause)) => match cause.cause() {
            generation::Cause::Storage(rejected) => {
                terminal(&("gRPC storage", &rejected.cause))
            }
            generation::Cause::Close { storage, failure } => {
                terminal(&("gRPC retirement", failure, storage.map(|value| &value.cause)))
            }
        },
    };
    match result {
        Ok(output) => output,
        Err(lending::Error::Build(cause)) => terminal(&("gRPC construction", &cause)),
        Err(lending::Error::Run(cause)) => terminal(&("gRPC session", cause.cause())),
    }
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
        let storage = settings::Settings::try_new(carrier, limits, waiters)
            .map_err(Failure::Settings)?;
        let peers = service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(address, address),
        );
        let setup = storage.try_connector(
            time::Duration::from_millis(200), time::Duration::from_secs(1),
        ).map_err(Failure::Settings)?;
        Ok(Self { storage, setup, peers })
    }

    pub fn enter<R, Report: io::Report>(
        self,
        run: impl for<'app, 'life, 'd> FnOnce(
            session::App<'app, 'life, 'd, Owner<'life, 'd>, Report>,
            channel::Handle<'app, 'life, 'd, Provider<'life, 'd>>,
        ) -> R,
        policy: &mut Report,
        terminal: fn(&dyn std::fmt::Debug) -> !,
    ) -> Result<R, Failure> {
        let Self { storage, setup, peers } = self;
        let layout = Needs::from_tree(&setup)
            .and_then(|needs| needs.resolve::<timing::Balanced>())
            .map_err(Failure::Claim)?;
        let mut completion = session::Completion::new();
        Ok(scope::Driver::new(layout).try_run(
            storage,
            scope::Run::new::<settings::Settings, (), _, Report>(|storage, mut session| {
                let port = storage.pinned().get_ref();
                let root = port.try_bind::<Network>(setup, peers, &mut session.driver())
                    .map_err(lending::Error::Build)?;
                let completed = match session.admit(None) {
                    Ok(session) => session.with_quiesce(root, GUARD, |mut app| {
                        let handle = app.root_client();
                        run(app, handle)
                    }),
                    Err(failed) => failed.complete(),
                };
                completed.finish(&mut completion)
            }),
            policy,
            |result| finish(result, terminal),
        ))
    }

    pub fn enter_peer<R, Report: io::Report>(
        self,
        bound: socket::Listener,
        run: impl for<'app, 'life, 'd, 'watch, 'port, 'w, 'handle> FnOnce(
            session::App<
                'app, 'life, 'd,
                Root<Owner<'life, 'd>, Peer<'watch, 'port, 'w, 'd>>, Report,
            >,
            channel::Handle<'app, 'life, 'd, Provider<'life, 'd>>,
            server::Handle<'handle, 'w, 'd, wire::Identity, KeyTag<1>>,
        ) -> R,
        policy: &mut Report,
        terminal: fn(&dyn std::fmt::Debug) -> !,
    ) -> Result<R, Failure> {
        let capacity = driver::route::table::conn::Capacity::fixed::<1>();
        let peer = server::Plan::<wire::Identity, KeyTag<1>>::new(capacity, wire::Identity)
            .with_receive(read::Config {
                slots: NonZero::<u32>::MIN.saturating_add(3),
                chunks: NonZero::<u32>::MIN.saturating_add(3),
                bytes: NonZero::<u32>::MIN.saturating_add((64 << 10) - 1),
            })
            .map_err(Failure::Receive)?;
        let Self { storage, setup, peers } = self;
        let needs = Needs::from_tree(&setup).map_err(Failure::Claim)?;
        let layout = listener::topology::Layout::<KeyTag<1>, receive::Owned>::new(capacity)
            .include_in(needs)
            .and_then(|needs| needs.apply_to(
                driver::settings::Config::for_profile::<timing::Balanced>()
                    .with_receive(driver::settings::Receive::fixed::<4, { 16 << 10 }>()),
            ))
            .map_err(Failure::Claim)?;
        let mut completion = session::Completion::new();
        Ok(scope::Driver::new(layout).try_run(
            storage,
            scope::Run::new::<settings::Settings, (), _, Report>(|storage, mut session| {
                let peer_port = peer.try_build(session.driver().storage())
                    .map_err(creation::Error::Allocation).map_err(lending::Error::Build)?;
                let port = storage.pinned().get_ref();
                let root = port.try_bind::<Network>(setup, peers, &mut session.driver())
                    .map_err(lending::Error::Build)?;
                let hash = HashState::new(&session.driver(), listener::Domain::for_listener(1));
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
                        wire: wire::domain::Local::new(wire::Identity),
                    },
                    (|cause| cause.eliminate()) as fn(wire::open::Error<'_, wire::Identity>),
                    hash,
                    &watch,
                    &mut session.driver(),
                ).map_err(lending::Error::Build)?;
                let peer = native.handle();
                let completed = match session.admit(None) {
                    Ok(session) => session.with_quiesce(Root { grpc: root, peer: native }, GUARD, |mut app| {
                        let client = app.root_client();
                        run(app, client, peer)
                    }),
                    Err(failed) => failed.complete(),
                };
                completed.finish(&mut completion)
            }),
            policy,
            |result| finish(result, terminal),
        ))
    }
}
