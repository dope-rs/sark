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
    Config,
    port::{Port, config, ready},
};
use dope::core::BranchError;
use dope::core::driver::route::table::conn;
use dope::manifold::{service, service::health};
use dope::runtime::process;
use sark_fiber::Throughput;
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

#[cartel_pg::database]
mod database {
    pub(super) struct User {
        pub id: i64,
        pub name: String,
    }

    impl User {
        pub fn by_id(id: i64) -> User {
            Self::filter(|user| user.id.eq(id)).one()
        }

        pub fn above(id: i64) -> Vec<User> {
            Self::filter(|user| user.id.gt(id))
                .order_by(|user| user.id.asc())
                .all()
        }

        pub fn rename(id: i64, new_name: &str) {
            Self::filter(|user| user.id.eq(id)).update(|user| user.name.set(new_name))
        }
    }
}

use database::{Schema, User, UserView};

type Setup = BranchError<BranchError<cartel_pg::ConfigError, health::Error>, worker::Error>;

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

fn serve(
    (input, limits): (Server, config::Configuration<impl ready::Policy>),
    context: process::Context<'_>,
) -> Result<dope::core::executor::Requested<process::Shutdown<'_>>, Setup> {
    let Server {
        user,
        secret,
        database,
        addr,
        server,
    } = input;
    let auth = Config::new(user, secret, database)
        .map_err(|error| BranchError::First(BranchError::First(error)))?;
    let port = Port::<Schema, PG_CONNECTOR_ID>::plan(auth, limits);
    let snapshot = service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(addr, addr),
    );
    let assembly = port
        .try_tcp(snapshot, PG_RECONNECT_BACKOFF, Duration::from_secs(30))
        .map_err(|error| BranchError::First(BranchError::Second(error)))?;
    let (result, output) = sark::serve! {
        plan: server.plan::<KeyTag<DATE_UPDATER_ID>>(),
        context,
        provider: assembly,
        config: sark_fiber::Config::new(MAX_CONNECTIONS),
        report: worker::Output::default(),
        routes: {
            GET "/users/:id" => request(path)
            async(capacity = MAX_CONNECTIONS, body = discarded)
            async |request: Lookup<'_>, pg| -> body::Keyed<'_> {
                let key = body::key(request.id)?;
                let result = async {
                    let user = User::by_id(pg, body::id(key.as_bytes())?).await?;
                    body::one("user ", user.decode()?)
                }.await;
                Ok(body::reply(key, result))
            },
            POST "/tx/:id/:name" => request(path)
            async(capacity = MAX_CONNECTIONS, body = discarded)
            async |request: Rename<'_>, pg| -> body::Keyed<'_> {
                let key = body::key(request.id)?;
                let result = async {
                    let id = body::id(key.as_bytes())?;
                    let name = std::str::from_utf8(request.name.as_slice()).map_err(body::Error::Text)?;
                    let tx = pg.begin().await?;
                    let changed = async {
                        User::rename(&tx, id, name).await?;
                        User::by_id(&tx, id).await
                    }.await;
                    let user = match (changed, tx.rollback().await) {
                        (Ok(row), Ok(())) => row,
                        (Err(error), Ok(())) | (Ok(_), Err(error)) => return Err(error.into()),
                        (Err(operation), Err(rollback)) => {
                            return Err(body::Error::Rollback { operation, rollback });
                        }
                    };
                    body::one("inside-tx user ", user.decode()?)
                }.await;
                Ok(body::reply(key, result))
            },
            GET "/users" => async(capacity = MAX_CONNECTIONS, body = discarded)
            async |_: (), pg| -> body::Answer<&'static [u8]> {
                let result = async {
                    let rows = User::above(pg, 0).await?;
                    body::list(&rows)
                }.await;
                body::reply(body::EMPTY, result)
            },
        }
    };
    worker::finish_run(result, output).map_err(BranchError::Second)
}

fn prepare(
    input: input::Postgres,
) -> Result<(process::Process, Server), Error<config::Error, Setup>> {
    let input::Postgres {
        bind,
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
    error::write(format_args!(
        "sark pg: listening on http://{bind}, upstream pg {addr}, pick={policy:?}"
    ))
    .map_err(Error::Output)?;
    let cpus = Cpu::current().map_err(Error::Affinity)?;
    let layout = process::Process::pinned(cpus.into_iter().take(1)).map_err(Error::Create)?;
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
            let limits = config::Configuration::<ready::RoundRobin>::new(caps)?;
            let (layout, server) = prepare(input)?;
            layout.run([(server, limits)], serve).map_err(Error::Run)
        }
        input::PickPolicy::LeastInflight => {
            let limits = config::Configuration::<ready::LeastInflight>::new(caps)?;
            let (layout, server) = prepare(input)?;
            layout.run([(server, limits)], serve).map_err(Error::Run)
        }
    }
}

fn main() -> ExitCode {
    match start() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => error.report(),
    }
}
