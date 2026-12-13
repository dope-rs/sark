use std::{
    cell::Cell,
    io,
    mem::MaybeUninit,
    net::SocketAddr,
    process::{ExitCode, Termination},
    time::Duration,
};

use dope::core::{driver::route::KeyTag, platform::affinity::Cpu};

mod error;
mod text;
use error::Error;
pub mod input;
mod provider;

use cartel_pg::{
    Config,
    port::{Port, config, ready},
};
use dope::core::driver::route::table::conn;
use dope::core::{BranchError, client::provider::Failure, executor};
use dope::manifold::{app::env, network::wire::Identity, service, service::health};
use dope::net::tcp::Tcp;
use dope::runtime::process;
use sark_fiber::{Throughput, run::Log, server::Place};
use sark_h1::server::listener;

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

cartel_pg::pg_database! {
    #[catalog]
    struct Schema;
    struct User {
        pub id: i64,
        pub name: String,
    }

    impl User {
        pub fn by_id(id: i64) -> User {
            Self::filter(|user| user.id.eq(id)).one()
        }

        pub fn above(id: i64) -> cartel_pg::Rows<User> {
            Self::filter(|user| user.id.gt(id))
                .order_by(|user| user.id.asc())
                .rows()
        }

        pub fn rename(id: i64, new_name: &str) {
            Self::filter(|user| user.id.eq(id)).update(|user| user.name.set(new_name))
        }
    }
}

type Setup = BranchError<
    BranchError<cartel_pg::ConfigError, health::Error>,
    BranchError<Option<io::Error>, io::Error>,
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

struct Server {
    user: String,
    secret: String,
    database: String,
    addr: SocketAddr,
    server: listener::Config<KeyTag<HTTP_LISTENER_ID>, Throughput>,
}

fn serve<'run>(
    input: Server,
    limits: config::Config<impl ready::Policy + 'run>,
    context: process::Context<'run>,
) -> Result<executor::Requested<process::Shutdown<'run>>, Setup> {
    let Server {
        user,
        secret,
        database,
        addr,
        server,
    } = input;
    let auth = Config::try_new(user, secret, database)
        .map_err(|error| BranchError::First(BranchError::First(error)))?;
    let port = Port::<(Schema, _), PG_CONNECTOR_ID>::plan(auth, limits);
    let snapshot = service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(addr, addr),
    );
    let assembly = port
        .assemble::<env::Bundle<Tcp, Identity, Throughput>>(
            snapshot,
            PG_RECONNECT_BACKOFF,
            Duration::from_secs(30),
        )
        .map_err(|error| BranchError::First(BranchError::Second(error)))?;
    let plan = server.plan::<KeyTag<DATE_UPDATER_ID>>();
    let mut place = Default::default();
    let mut close = MaybeUninit::uninit();
    let mut failure = None;
    let errors = Cell::new(None);
    let mut output = Log(&errors);
    let result =
        provider::prepare(&plan, &assembly, context, &mut place).and_then(|(clock, native)| {
            let result = native.run(
                (),
                (plan, assembly),
                |(plan, assembly), _storage, core, (source, input): &mut (_, _), root| {
                    let (routes, listener) = root.split().1.split();
                    let (_, client) = routes.split().0.split();
                    let result = sark::serve! {
                    plan,
                    provider: assembly,
                    config: sark_fiber::Config::new(MAX_CONNECTIONS),
                    clock: &clock,
                    core,
                    client: (source, client.rank::<PG_CONNECTOR_ID>()),
                    listener: (input,listener.rank::<HTTP_LISTENER_ID>()),
                    routes: {
                        GET "/users/:id" => request(path)
                        async(capacity = MAX_CONNECTIONS, body = discarded)
                        async |request: Lookup<'_>, pg| -> Result<_, text::Text<&[u8], _>> {
                            let key = text::key(request.id)?;
                            let result = async {
                                let user = User::by_id(pg, text::id(key.as_bytes())?).await?;
                                text::one("user ", user.decode()?)
                            }.await;
                            Ok(text::reply(key, result))
                        },
                        POST "/tx/:id/:name" => request(path)
                        async(capacity = MAX_CONNECTIONS, body = discarded)
                        async |request: Rename<'_>, pg| -> Result<_, text::Text<&[u8], _>> {
                            let key = text::key(request.id)?;
                            let result = async {
                                let id = text::id(key.as_bytes())?;
                                let name = std::str::from_utf8(request.name.as_slice())?;
                                let tx = pg.begin().await?;
                                let changed = async {
                                    User::rename(&tx, id, name).await?;
                                    User::by_id(&tx, id).await
                                }.await;
                                let user = match (changed, tx.rollback().await) {
                                    (Ok(row), Ok(())) => row,
                                    (Err(error), Ok(())) => return Err(error.into()),
                                    (Ok(row), Err(error)) => {
                                        drop(row);
                                        return Err(error.into());
                                    }
                                    (Err(ref operation), Err(ref rollback)) => {
                                        return Err(text::Error::rollback(operation, rollback));
                                    }
                                };
                                text::one("inside-tx user ", user.decode()?)
                            }.await;
                            Ok(text::reply(key, result))
                        },
                        GET "/users" => async(capacity = MAX_CONNECTIONS, body = discarded)
                        async |_: (), pg| {
                            let result = async {
                                let rows = User::above(pg, 0).await?;
                                text::list(&rows)
                            }.await;
                            text::reply(text::EMPTY, result)
                        },
                    }
                    };
                    Place::retain(result, &mut failure)
                },
                &mut output,
            );
            Failure::resolve(result, &mut close)
        });
    output.resolve(result).map_err(BranchError::Second)
}

fn prepare(
    input: input::Postgres,
) -> Result<(process::Runtime, Server), Error<config::Error, Setup>> {
    let input::Postgres {
        listener: input::Listener { bind },
        addr,
        user,
        secret,
        database,
        policy,
    } = input;
    let server = listener::Config::<KeyTag<HTTP_LISTENER_ID>, Throughput>::tcp(
        bind,
        conn::Capacity::fixed::<MAX_CONNECTIONS>(),
        Duration::from_secs(10),
    );
    Log::try_write(format_args!(
        "sark pg: listening on http://{bind}, upstream pg {addr}, pick={policy:?}"
    ))
    .map_err(Error::Output)?;
    let cpus = Cpu::current().map_err(Error::Affinity)?;
    let layout = process::Runtime::pinned(cpus.into_iter().take(1)).map_err(Error::Create)?;
    Ok((
        layout,
        Server {
            user,
            secret,
            database,
            addr,
            server,
        },
    ))
}

fn start() -> Result<(), Error<config::Error, Setup>> {
    let input = input::Postgres::try_parse().map_err(Error::Input)?;
    let caps = config::Capacities {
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
    };
    match input.policy {
        input::PickPolicy::RoundRobin => {
            let limits = config::Config::<ready::RoundRobin>::new(caps)?;
            let (layout, server) = prepare(input)?;
            layout
                .run([(server, limits)], |(server, limits), context| {
                    serve(server, limits, context)
                })
                .map_err(Error::Run)
        }
        input::PickPolicy::LeastInflight => {
            let limits = config::Config::<ready::LeastLoad>::new(caps)?;
            let (layout, server) = prepare(input)?;
            layout
                .run([(server, limits)], |(server, limits), context| {
                    serve(server, limits, context)
                })
                .map_err(Error::Run)
        }
    }
}

fn main() -> ExitCode {
    match start() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => error.report(),
    }
}
