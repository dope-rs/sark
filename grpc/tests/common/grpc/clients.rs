use dope::core::dope_sys::io::reactor::event::{self, Reclaimed};
use dope::core::driver::life::creation::Cause;
use std::{net, num::NonZero, pin, time};

use dope::core::driver::route::KeyTag;
use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::{Config, Receive, Resource as _, errors};
use dope::core::executor::{
    Build as _,
    session::{self, PROPAGATE},
};
use dope::core::io::socket;
use dope::core::topology::lending;
use dope::manifold::app::{creation, env, receive};
use dope::manifold::client::conn::engine::Machine;
use dope::manifold::client::session::codec::staging;
use dope::manifold::network::client::topology::plan;
use dope::manifold::network::listener::topology::Layout;
use dope::manifold::network::wire::open;
use dope::manifold::network::{listener, wire};
use dope::manifold::service::bindings::failures;
use dope::manifold::service::{discover, sync};
use dope::manifold::{service, timing};
use dope::net::tcp;
use dope::runtime::random::HashState;
use dope_fiber::net::{read, server};
use dope_test::harness::GUARD;
use sark_grpc::client::{
    config::Limits,
    manifold::{Driver, channel, settings},
};
use sark_h2::conn::config;

const MAX_CONNECTIONS: usize = u32::MAX as usize;
type Network = env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>;
type Provider<'life, 'd> = &'life channel::Port<'d>;
type Owner<'life, 'd> = Machine<
    'life,
    'd,
    KeyTag<0>,
    Driver<'life, 'd, KeyTag<0>>,
    service::Pool<
        'd,
        KeyTag<0>,
        tcp::Tcp,
        sync::Preserve,
        net::SocketAddr,
        16,
        discover::Silent<MAX_CONNECTIONS>,
    >,
    Network,
>;
type Peer<'watch, 'port, 'w, 'd, F> =
    server::Listener<'watch, 'port, 'w, 'd, KeyTag<1>, tcp::Tcp, wire::Identity, F>;
type SessionRun<R> = Result<Result<R, session::Error<R>>, creation::Error>;

pub struct Shutdown(Option<crate::common::Reported>);

impl Shutdown {
    fn finish<R>(self, value: R) -> Result<R, Failure<R>> {
        match self.0 {
            Some(event) => Err(Failure::Retirement(event)),
            None => Ok(value),
        }
    }
}

impl event::Report for Shutdown {
    type Event = crate::common::Reported;

    fn report(&mut self, event: crate::common::Reported) {
        if !matches!(event, Reclaimed::Shutdown) && self.0.is_none() {
            self.0 = Some(event);
        }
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
pub enum Failure<T = ()> {
    Carrier(config::Error),
    Settings(settings::Error),
    Claim(errors::Claim),
    Receive(read::Capacity),
    Native(String),
    Build(creation::Error),
    Session(session::Error<T>),
    Retirement(crate::common::Reported),
}

fn completed<R>(result: Result<SessionRun<R>, Failure<R>>) -> Result<R, Failure<R>> {
    result?.map_err(Failure::Build)?.map_err(Failure::Session)
}

pub struct Plan {
    storage: settings::Settings,
    pub setup: plan::Plan<KeyTag<0>, MAX_CONNECTIONS, plan::Standard, plan::External<staging::Direct>>,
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
        let carrier = config::Validated::new(config::Config {
            stream_capacity: capacity,
            ..Default::default()
        })
        .map_err(Failure::Carrier)?;
        let storage =
            settings::Settings::try_new(carrier, limits, waiters).map_err(Failure::Settings)?;
        let peers = service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(address, address),
        );
        let setup = storage
            .try_plan(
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

    pub fn enter<R>(
        self,
        run: impl for<'app, 'client, 'env, 'life, 'd> FnOnce(
            &mut session::App<'app, 'env, 'd, Owner<'life, 'd>, Shutdown>,
            channel::Handle<'client, 'life, 'd, Provider<'life, 'd>>,
        ) -> R,
    ) -> Result<R, Failure<R>> {
        let Self {
            storage,
            setup,
            peers,
        } = self;
        let layout = Needs::from_tree(&setup)
            .and_then(|needs| needs.resolve::<timing::Balanced>())
            .map_err(Failure::Claim)?;
        let mut retired = Shutdown(None);
        let mut place = Default::default();
        let native = ().try_build(layout, &mut place).map_err(|error| {
            Failure::Native(format!(
                "{:?}",
                Cause::<settings::Error>::Create(error.kind())
            ))
        })?;
        let result = completed(
            native
                .try_run(
                    storage,
                    (setup, peers, run),
                    |(setup, peers, run), storage, core, domains, seed| -> SessionRun<R> {
                        let (_, client) = seed.split().1.split();
                        let port = storage.pinned().get_ref();
                        let root = port.try_bind::<Network, _, _>(
                            setup,
                            peers,
                            wire::Identity,
                            failures::Root,
                            core.driver(),
                            (domains, client.rank::<0>()),
                        )?;
                        Ok(PROPAGATE.run(core, root, GUARD, |app| {
                            let handle = app.provide(pin::Pin::new(&port));
                            run(app, handle)
                        }))
                    },
                    &mut retired,
                )
                .map_err(|error| {
                    Failure::Native(format!(
                        "{:?}",
                        Cause::Domain(error.cause().map_storage(|rejected| &rejected.cause))
                    ))
                }),
        )?;
        retired.finish(result)
    }

    pub fn enter_peer<R, F>(
        self,
        bound: socket::Listener,
        failed: F,
        run: impl for<'app, 'client, 'env, 'life, 'd, 'watch, 'port, 'w, 'handle> FnOnce(
            &mut session::App<
                'app,
                'env,
                'd,
                Root<Owner<'life, 'd>, Peer<'watch, 'port, 'w, 'd, F>>,
                Shutdown,
            >,
            channel::Handle<'client, 'life, 'd, Provider<'life, 'd>>,
            server::Handle<'handle, 'w, 'd, wire::Identity, KeyTag<1>>,
        ) -> R,
    ) -> Result<R, Failure<R>>
    where
        F: for<'a> FnMut(open::Error<'a, wire::Identity>),
    {
        let capacity = Capacity::fixed::<1>();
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
        let layout =
            Layout::<KeyTag<1>, receive::Delivery<receive::Retained, false, false>>::new(capacity)
                .include_in(needs)
                .and_then(|needs| {
                    needs.apply_to(
                        Config::for_profile::<timing::Balanced>().with_receive(Receive::fixed::<
                            4,
                            { 16 << 10 },
                        >(
                        )),
                    )
                })
                .map_err(Failure::Claim)?;
        let mut retired = Shutdown(None);
        let mut place = Default::default();
        let native = ().try_build(layout, &mut place).map_err(|error| {
            Failure::Native(format!(
                "{:?}",
                Cause::<settings::Error>::Create(error.kind())
            ))
        })?;
        let result = completed(
            native
                .try_run(
                    storage,
                    (setup, peers, peer, bound, failed, run),
                    |(setup, peers, peer, bound, failed, run),
                     storage,
                     core,
                     (domains, server): &mut (_, _),
                     seed|
                     -> SessionRun<R> {
                        let (routes, client) = seed.split().1.split();
                        let local = peer
                            .try_build(core.driver().storage())
                            .map_err(creation::Error::Allocation)?;
                        let port = storage.pinned().get_ref();
                        let root = port.try_bind::<Network, _, _>(
                            setup,
                            peers,
                            wire::Identity,
                            failures::Root,
                            core.driver(),
                            (domains, client.rank::<0>()),
                        )?;
                        let hash = HashState::new(core.driver(), listener::Domain::for_listener(1));
                        let watch = listener::Watch::new();
                        let native =
                            server::Listener::<KeyTag<1>, tcp::Tcp, wire::Identity, _>::adopt(
                                &local,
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
                                failed,
                                hash,
                                &watch,
                                core.driver(),
                                (routes.split().1.rank::<1>(), server),
                            )?;
                        let peer = native.handle();
                        Ok(PROPAGATE.run(
                            core,
                            Root {
                                grpc: root,
                                peer: native,
                            },
                            GUARD,
                            |app| {
                                let client = app.provide(pin::Pin::new(&port));
                                run(app, client, peer)
                            },
                        ))
                    },
                    &mut retired,
                )
                .map_err(|error| {
                    Failure::Native(format!(
                        "{:?}",
                        Cause::Domain(error.cause().map_storage(|rejected| &rejected.cause))
                    ))
                }),
        )?;
        retired.finish(result)
    }
}
