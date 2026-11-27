use std::{
    net::SocketAddr,
    process::{ExitCode, Termination},
    time::Duration,
};

use dope::core::{driver::route::KeyTag, platform::affinity::Cpu};

mod body;
mod error;
use error::Error;
pub mod input;
mod worker;

use cartel_pg::{
    Config, PgRow, PgTable,
    api::{Client, Context},
    pg_instance,
    port::{Port, config, ready},
    query_group,
};
use dope::core::BranchError;
use dope::core::driver::life::{creation, domain as generation};
use dope::core::driver::route::table::conn;
use dope::core::driver::settings::claim;
use dope::core::driver::storage;
use dope::manifold::{BuildError, service};
use dope::manifold::app::env::Bundle;
use dope::net::tcp::Tcp;
use dope::manifold::network::wire::{Identity, domain};
use dope::core::executor;
use dope::runtime::process;
use dope::core::executor::{Build as _, session};
use dope::core::topology::lending;
use dope_fiber::task::storage::scope::Brand;
use sark_fiber::{Throughput, server::PrepareError};
use sark_h1::server::{date::Clock, listener, run};

const MAX_CONNECTIONS: usize = 1024;
const HTTP_LISTENER_ID: u8 = 0;
const DATE_UPDATER_ID: u8 = 1;
const PG_CONNECTOR_ID: u8 = 2;
const PG_CONNECTIONS: usize = 4;
const PG_PENDING_REQUESTS_PER_CONNECTION: usize = 16;
const PG_REQUEST_FRAMES: usize = PG_CONNECTIONS * PG_PENDING_REQUESTS_PER_CONNECTION;
const PG_REQUEST_FRAME_CAPACITY: usize = 4 * 1024;
const PG_RESPONSE_BUFFER_CAPACITY: usize = 256 * 1024 * 1024;
const PG_RESPONSE_FRAME_CAPACITY: usize = 16 * 1024 * 1024;
const PG_RESPONSE_ITEMS: usize = 65_536;
const PG_INFLIGHT: usize = PG_REQUEST_FRAMES;
const PG_WAITERS: usize = PG_REQUEST_FRAMES;
const PG_NOTIFICATIONS: usize = 1024;
const PG_NOTIFICATION_BUFFER_CAPACITY: usize = 4 * 1024 * 1024;
const PG_RECONNECT_BACKOFF: Duration = Duration::from_millis(500);

#[derive(PgTable, PgRow)]
struct User {
    id: i64,
    name: String,
}

#[query_group]
impl User {
    fn by_id(id: i64) -> User {
        User::filter(User::id == id).one()
    }

    fn above(id: i64) -> Vec<User> {
        User::filter(User::id > id).order_by(User::id).all()
    }

    fn rename(id: i64, new_name: &str) {
        User::filter(User::id == id).update(User::name = new_name)
    }
}

pg_instance! { Db: User }

type Setup = BranchError<
    BranchError<cartel_pg::ConfigError, health::Error>,
    BranchError<PrepareError, worker::Error>,
>;

#[sark::request]
struct Lookup {
    #[path]
    id: storage::Shared,
}

#[sark::request]
struct Rename {
    #[path]
    id: storage::Shared,
    #[path]
    name: storage::Shared,
}

#[sark::handler]
async fn get_user<'app, 'port: 'app, 'd: 'port, B: ?Sized>(
    request: Lookup,
    pg: &Client<Context<'app, 'port, 'd, B, Db, PG_CONNECTOR_ID>>,
) -> body::Keyed<'d> {
    let key = body::key(request.id)?;
    let result = async {
        let user = User::by_id(*pg, body::id(key.as_bytes())?).await?;
        body::one("user ", user.decode()?)
    }
    .await;
    Ok(body::reply(key, result))
}

#[sark::handler]
async fn rename_in_tx<'app, 'port: 'app, 'd: 'port, B: ?Sized>(
    request: Rename,
    pg: &Client<Context<'app, 'port, 'd, B, Db, PG_CONNECTOR_ID>>,
) -> body::Keyed<'d> {
    let key = body::key(request.id)?;
    let result = async {
        let id = body::id(key.as_bytes())?;
        let name = std::str::from_utf8(request.name.as_slice()).map_err(body::Error::Text)?;
        let tx = pg.transaction().begin().await?;
        let changed = async {
            User::rename(&tx, id, name).await?;
            User::by_id(&tx, id).await
        }
        .await;
        let user = match (changed, tx.rollback().await) {
            (Ok(row), Ok(())) => row,
            (Err(error), Ok(())) | (Ok(_), Err(error)) => return Err(error.into()),
            (Err(operation), Err(rollback)) => {
                return Err(body::Error::Rollback {
                    operation,
                    rollback,
                });
            }
        };
        body::one("inside-tx user ", user.decode()?)
    }
    .await;
    Ok(body::reply(key, result))
}

#[sark::handler]
async fn list_users<'app, 'port: 'app, 'd: 'port, B: ?Sized>(
    pg: &Client<Context<'app, 'port, 'd, B, Db, PG_CONNECTOR_ID>>,
) -> body::Answer<&'static [u8]> {
    let result = async {
        let rows = User::above(*pg, 0).await?;
        body::list(&rows)
    }
    .await;
    body::reply(body::EMPTY, result)
}

sark::define_route! {
    App<'app, 'port: 'app, 'd: 'port, B: ?Sized>:
        Client<Context<'app, 'port, 'd, B, Db, PG_CONNECTOR_ID>> => {
        GET "/users/:id" => request(path) async(capacity = MAX_CONNECTIONS, body = discarded) get_user,
        POST "/tx/:id/:name" => request(path) async(capacity = MAX_CONNECTIONS, body = discarded) rename_in_tx,
        GET "/users" => async(capacity = MAX_CONNECTIONS, body = discarded) list_users,
    }
}

struct Server<P: ready::Policy> {
    user: String,
    secret: String,
    database: String,
    addr: SocketAddr,
    limits: config::Configuration<P>,
    server: listener::Config<KeyTag<HTTP_LISTENER_ID>, Throughput>,
}

impl<P: ready::Policy> Server<P> {
    fn run<'run>(
        self,
        context: process::Context<'run>,
    ) -> Result<dope::core::executor::Requested<process::Shutdown<'run>>, Setup> {
        let Self {
            user,
            secret,
            database,
            addr,
            limits,
            server,
        } = self;
        let auth = Config::new(user, secret, database)
            .map_err(|error| BranchError::First(BranchError::First(error)))?;
        let port = Port::<(Db, P), PG_CONNECTOR_ID>::plan(auth, limits);
        let snapshot = service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(addr, addr),
        );
        let assembly = port
            .assemble::<Bundle<Tcp, Identity, Throughput>>(
                snapshot,
                PG_RECONNECT_BACKOFF,
                Duration::from_secs(30),
            )
            .map_err(|error| BranchError::First(BranchError::Second(error)))?;
        let mut output = worker::Output::default();
        let (plan, config) = (
            server.plan::<KeyTag<DATE_UPDATER_ID>>(),
            sark_fiber::Config::new(MAX_CONNECTIONS),
        );
        let clock = Clock::new()
            .map_err(|error| BranchError::Second(BranchError::First(PrepareError::Date(error))))?;
        let provider = assembly;
        let mut completion = session::Completion::new();
        let layout = claim::Needs::from_tree(&(&provider, &plan))
            .and_then(|needs| needs.apply_to(plan.config()))
            .map_err(PrepareError::Layout)
            .map_err(BranchError::First)
            .map_err(BranchError::Second)?;
        let operation = Run {
            provider, http: plan, clock, tasks: config, report: &mut completion,
        };
        let mut attempt = creation::Attempt::new();
        let mut teardown = generation::Teardown::default();
        let outcome = match context.try_build(&mut attempt, layout) {
            Ok(generation) => executor::enter(generation, &mut teardown, (), operation, &mut output)
                .map_err(BranchError::Second),
            Err(cause) => Err(BranchError::First(generation::Rejected {
                cause, operation: ((), operation),
            })),
        };
        worker::finish_run(outcome, &mut output)
            .map_err(BranchError::Second)
            .map_err(BranchError::Second)
    }
}

type Install = BranchError<
    BuildError<cartel_pg::port::Build>,
    BuildError<sark_h1::server::listener::bind::Error>,
>;

struct Run<'r, P: ready::Policy> {
    provider: cartel_pg::port::Node<(Db, P), PG_CONNECTOR_ID, Bundle<Tcp, Identity, Throughput>>,
    http: run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, Throughput>,
    clock: Clock,
    tasks: sark_fiber::Config,
    report: &'r mut session::Completion,
}

impl<'r, P: ready::Policy, Q: executor::Startup, Report: dope::core::io::Report> executor::Op<(), Q, Report> for Run<'r, P> {
    type Output = lending::Result<
        'r, Install, Result<executor::Requested<Q>, run::ExecutionError>, Q::Error,
    >;

    fn run<'scope, 'life, 'p, 'd>(
        self,
        _: storage::Loan<'life, 'p, 'd, ()>,
        mut session: session::Session<'scope, 'life, 'd, Q, Report>,
    ) -> Self::Output
    where
        'd: 'p,
        'p: 'life,
        'life: 'scope,
        Self: 'd,
        Q: 'd,
    {
        let Self { provider, http, clock, tasks, report } = self;
        let cartel_pg::port::Node { settings, set, plan } = provider;
        let (port, protocol, ingress) = settings.prepare(&mut session.driver())
            .map_err(BuildError::Factory)
            .map_err(BranchError::First)
            .map_err(lending::Error::Build)?;
        let native = port.try_bind::<Bundle<Tcp, Identity, Throughput>>(
            protocol, ingress, plan, set, &mut session.driver(),
        )
        .map_err(BuildError::Create)
        .map_err(BranchError::First)
        .map_err(lending::Error::Build)?;
        let mut watch = run::Watch::new();
        let (result, ()) = session.with_provider(report, native, |mut session| {
            let client = session.root_client();
            let completed = Brand::with(|brand| {
                let hash = dope::runtime::random::HashState::new(&session.driver(),
                    dope::manifold::network::listener::Domain::for_listener(HTTP_LISTENER_ID),
                );
                let (prepared, deadline) = match http.prepare_in(
                    domain::Local::new(Identity), &clock, hash, &mut session.driver(),
                ) {
                    Ok(prepared) => prepared,
                    Err(cause) => return session.reject(BuildError::Create(cause)),
                };
                let mut session = match session.admit(None) {
                    Ok(session) => session,
                    Err(failed) => return failed.complete(),
                };
                let mut driver = session.driver();
                let app = match App::try_new::<_, Identity, KeyTag<HTTP_LISTENER_ID>, _>(
                    brand, &client, tasks, prepared.binding(driver.driver_ref()),
                    deadline, &clock,
                ) {
                    Ok(app) => app,
                    Err(cause) => return session.reject(BuildError::Factory(cause)),
                };
                let (watch, wait) = watch.split();
                let http = match prepared.build(app, watch, &mut driver) {
                    Ok(http) => http,
                    Err(cause) => return session.reject(BuildError::Create(cause)),
                };
                session.drive_until(http, wait)
            });
            (completed, ())
        });
        watch.finish(result).map_err(|cause| match cause {
            lending::Error::Build(cause) => lending::Error::Build(BranchError::Second(cause)),
            lending::Error::Run(cause) => lending::Error::Run(cause),
        })
    }
}

fn serve<'signal, P: ready::Policy>(
    input: input::Postgres,
    signal: o3::mem::slot::Vacant<'signal, dope::core::platform::signal::Receiver>,
) -> Result<(), Error<'signal, config::Error, Setup>> {
    let input::Postgres {
        bind,
        addr,
        user,
        secret,
        database,
        policy,
    } = input;
    let limits = config::Configuration::new(config::Capacities {
        connections: PG_CONNECTIONS,
        inflight: PG_INFLIGHT,
        admission_waiters: PG_WAITERS,
        requests: config::Request {
            frames: PG_REQUEST_FRAMES,
            frame_bytes: PG_REQUEST_FRAME_CAPACITY,
        },
        responses: config::Response {
            items: PG_RESPONSE_ITEMS,
            bytes: PG_RESPONSE_BUFFER_CAPACITY,
            frame_bytes: PG_RESPONSE_FRAME_CAPACITY,
        },
        notifications: config::Notification {
            items: PG_NOTIFICATIONS,
            bytes: PG_NOTIFICATION_BUFFER_CAPACITY,
        },
    })?;
    let server = listener::Config::<KeyTag<HTTP_LISTENER_ID>, Throughput>::tcp(
        bind,
        conn::Capacity::fixed::<MAX_CONNECTIONS>(),
        Duration::from_secs(10),
    );

    error::write(format_args!(
        "sark pg: listening on http://{bind}, upstream pg {addr}, pick={policy:?}"
    ))
    .map_err(Error::Output)?;

    let cpus = Cpu::current().map_err(Error::Affinity)?;
    let layout = process::Process::pinned(cpus.into_iter().take(1)).map_err(Error::Create)?;
    layout
        .run(signal, [Server {
            user,
            secret,
            database,
            addr,
            limits,
            server,
        }], Server::run)
        .map_err(Error::Run)
}

fn start<'signal>(
    signal: o3::mem::slot::Vacant<'signal, dope::core::platform::signal::Receiver>,
) -> Result<(), Error<'signal, config::Error, Setup>> {
    let input = input::Postgres::try_parse().map_err(Error::Input)?;
    match input.policy {
        input::PickPolicy::RoundRobin => {
            serve::<ready::RoundRobin>(input, signal)
        }
        input::PickPolicy::LeastInflight => {
            serve::<ready::LeastInflight>(input, signal)
        }
    }
}

fn main() -> ExitCode {
    let mut signal = std::mem::MaybeUninit::uninit();
    match start(o3::mem::slot::Vacant::new(&mut signal)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => error.report(),
    }
}
