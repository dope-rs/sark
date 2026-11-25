use std::{net, pin::Pin, time};

use dope::core::driver::route::KeyTag;
use dope::core::driver::settings;
use dope::core::driver::settings::{claim, demands, errors};
use dope::manifold::app::{Host, env};
use dope::manifold::client::app::connect::Full;
use dope::manifold::client::app::failure::Observed;
use dope::manifold::client::app::request;
use dope::manifold::client::session::Target;
use dope::manifold::client::session::codec::staging;
use dope::manifold::network::client::Connector;
use dope::manifold::network::client::topology::plan;
use dope::manifold::{service, timing};
use dope::manifold::service::{bindings, discover, health, sync};
use dope::manifold::service::bindings::endpoint::Provider as _;
use dope::net::tcp;
use dope::manifold::network::wire;
use dope::runtime::executor;
use dope::runtime::executor::{drive, session};
use dope_fiber::{BlockOn as _, abi, wait};
use dope_test::{
    fibers,
    fibers::Wait,
    harness::{GUARD, signals},
};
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

/// Failure while waiting for a WebSocket connection.
#[derive(Debug)]
pub enum WaitError {
    Drive(fibers::Run),
    Deadline,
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
        app: channel::App<H, M>,
        run: impl for<'app, 'life, 'd> FnOnce(
            Scope<'app, 'life, 'd, Host<Connector<
                'd, 'd, KeyTag<0>, MAX_CONNECTIONS,
                bindings::Bound<'life, 'd, channel::Port<'d>, client::Logic<H, M>, KeyTag<0>, MAX_CONNECTIONS>,
                discover::Watched<channel::Demand<'life, 'd, net::SocketAddr>>,
                sync::Preserve, net::SocketAddr, (),
            >>>,
        ) -> R,
        policy: impl FnMut(dope::core::io::Reclaimed),
    ) -> Result<R, Error>
    where
        for<'life, 'd> bindings::Bound<
            'life, 'd, channel::Port<'d>, client::Logic<H, M>, KeyTag<0>, MAX_CONNECTIONS,
        >: Target<'d, KeyTag<0>, MAX_CONNECTIONS,
            Connect = Full, Failure = Observed, Requests = request::Enabled, Send = Shared,
        > + plan::Staged<'d, KeyTag<0>, staging::Buffered>,
    {
        let Self { address, config, capacity, waiters, backoff, receive } = self;
        let port = channel::Port::factory(config, capacity, waiters).map_err(Error::Config)?;
        let connector = plan::Layout::<KeyTag<0>, MAX_CONNECTIONS>::new(capacity).map_err(Error::Claim)?;
        let layout = claim::Needs::from_tree(&(&port, &connector))
            .and_then(|needs| needs.include(claim::Claim::new(settings::Routes::EMPTY).receive(receive)))
            .and_then(|needs| needs.resolve::<timing::Balanced>())
            .map_err(Error::Claim)?;
        Ok(dope_test::scope::Driver::new(layout).try_run(
            port,
            dope_test::scope::Run::new(|storage, mut session| {
                let port = storage.pinned().get_ref();
                let hash = dope::runtime::random::HashState::new(&session.driver(), health::Domain::DEFAULT);
                let set = service::Snapshot::from_one(
                    service::Revision::new(1), service::Endpoint::new(address, address),
                );
                let plan = port.plan(backoff.0, backoff.1).expect("WebSocket connection plan");
                let setup = app.bind(port);
                let wire = wire::domain::Local::new(wire::Identity);
                let pool = plan.bind(wire, hash)
                    .watch::<_, _, _, sync::Preserve, _, env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>, 16>(
                        setup, set, port.demand(), &mut session.driver(),
                    ).expect("WebSocket connector");
                let mut finish = session::Completion::new();
                let result = session.with_quiesce(&mut finish, Host::new(pool), GUARD, |mut app| {
                    let handle = app.client_with(
                        |root| root,
                        |context| {
                            let (root, bound) = context.into_parts();
                            root.manifold().get_ref().session().root().provide(bound)
                        },
                    );
                    run(Scope { run: app, handle })
                });
                result.as_ref().map_err(session::Error::cause).expect("WebSocket session");
                result.ok().expect("checked WebSocket session")
            }),
            policy,
            |result| {
                match &result {
                    Ok(_) => {}
                    Err(dope_test::scope::Error::Create(error)) => {
                        Err::<(), _>(error.kind()).expect("WebSocket driver creation");
                    }
                    Err(dope_test::scope::Error::Close(error)) => {
                        Err::<(), _>(error.cause().map_storage(|rejected| &rejected.cause))
                            .expect("WebSocket native retirement");
                    }
                }
                result.ok().expect("checked WebSocket native retirement")
            },
        ))
    }
}

/// Active WebSocket client bound to one application lifetime.
pub struct Scope<'app, 'life: 'app, 'd: 'life, D: executor::raw::App<'d>> {
    run: session::App<'app, 'life, 'd, D>,
    handle: client::Handle<'app, 'life, 'd, D>,
}

impl<'app, 'life: 'app, 'd: 'life, D> Scope<'app, 'life, 'd, D>
where
    D: executor::raw::App<'d>,
{
    #[must_use]
    pub const fn client(&self) -> client::Handle<'app, 'life, 'd, D> {
        self.handle
    }

    pub fn inspect<R>(&mut self, inspect: impl for<'a> FnOnce(Pin<&'a D>) -> R) -> R {
        self.run.inspect(|root| root, inspect)
    }

    pub fn drive<F>(&mut self, fiber: F) -> Result<F::Output, drive::Error>
    where
        F: abi::Fiber<'d>,
    {
        self.run.block_on(fiber)
    }

    /// Drives one fiber under the deterministic test watchdog.
    pub fn drive_within<F>(&mut self, fiber: F) -> Result<Option<F::Output>, fibers::Run>
    where
        F: abi::Fiber<'d>,
    {
        self.run
            .block_on(fibers::TEST.within(fiber))
            .map_err(fibers::Run::Drive)?
            .map_err(fibers::Run::Timer)
    }

    /// Waits until the peer's opening response is admitted.
    pub fn wait(&mut self) -> Result<Result<(), client::Active<wait::Error<'d>>>, WaitError> {
        let handle = self.handle;
        self.drive_within(handle.wait_active())
            .map_err(WaitError::Drive)?
            .ok_or(WaitError::Deadline)
    }

    /// Drives until a causal test signal reaches the requested count.
    pub fn try_until(
        &mut self,
        gate: &(impl signals::Progress + ?Sized),
        want: u32,
    ) -> Result<Wait, fibers::Run> {
        fibers::TEST.try_wait(&mut self.run, gate, want)
    }
}
