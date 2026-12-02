use std::process::{ExitCode, Termination};

use cartel_redis::protocol::parser::frame::raw::Groups;
use o3::buffer::write::Sink;
use sark::http::request::Bytes;
use sark_http::payload::response::{exact::Overflow, status::Code};
use sark_json::writing::{TryEncode, TrySize};
use scores::Scores;

const BOARD_KEY: &[u8] = b"sark:leaderboard";
const MAX_CONNECTIONS: usize = 1024;
const HTTP_LISTENER_ID: u8 = 0;
const DATE_UPDATER_ID: u8 = 1;
const REDIS_CONNECTOR_ID: u8 = 2;

mod error;
pub mod input;
mod scores;
pub mod store;
mod worker;

#[sark_json::json(try_encode)]
struct Added {
    ok: bool,
    added: u64,
    total: u64,
}

#[sark_json::json(try_encode)]
struct Position<'region> {
    user: Bytes<'region>,
    rank: u64,
    score: Option<f64>,
}

struct Line<T>(T);

impl<T: TrySize> TrySize for Line<T> {
    fn try_size(&self) -> Result<usize, Overflow> {
        Overflow::try_add(self.0.try_size()?, 1)
    }
}

impl<T: TryEncode> TryEncode for Line<T> {
    fn try_write<W: Sink>(&self, writer: &mut W) -> Result<(), W::Error> {
        self.0.try_write(writer)?;
        writer.write_slice(b"\n")
    }
}

#[sark::response(json)]
#[header("content-type", "application/json")]
#[header("x-board-key", "sark:leaderboard")]
struct Reply<T: TryEncode> {
    status: Code,
    body: Line<T>,
}

impl<T: TryEncode> Reply<T> {
    fn ok(body: T) -> Self {
        Self {
            status: Code::OK,
            body: Line(body),
        }
    }
}

type Failure<'region, 's, 'app, 'd> = store::Failure<'s, 'app, 'd, Bytes<'region>>;

#[sark_json::json(try_encode)]
struct Problem<'region, 's, 'app, 'd> {
    #[field(nested)]
    error: Failure<'region, 's, 'app, 'd>,
    added: Option<u64>,
}

type Error<'region, 's, 'app, 'd> = Reply<Problem<'region, 's, 'app, 'd>>;

impl<'region, 's, 'app, 'd> Error<'region, 's, 'app, 'd> {
    fn new(error: Failure<'region, 's, 'app, 'd>, added: Option<u64>) -> Self {
        Self {
            status: error.status(),
            body: Line(Problem { error, added }),
        }
    }
}

impl<'region, 's, 'app, 'd> From<Failure<'region, 's, 'app, 'd>> for Error<'region, 's, 'app, 'd> {
    fn from(error: Failure<'region, 's, 'app, 'd>) -> Self {
        Self::new(error, None)
    }
}

#[sark::request]
struct Submit {
    #[query("user", default = "")]
    user: o3::buffer::storage::Shared,
    #[query("value", default = "")]
    value: o3::buffer::storage::Shared,
}

#[sark::request(ordered)]
struct Top {
    #[query("n", default = "10")]
    n: o3::buffer::storage::Shared,
}

#[sark::request]
struct Rank {
    #[path]
    user: o3::buffer::storage::Shared,
}

sark::define_route! {
    App: cartel_redis::client::Node<REDIS_CONNECTOR_ID> => {
        POST "/score" => request(query) async(capacity = MAX_CONNECTIONS, body = discarded)
        async |request: Submit<'_>, redis| {
            let user = sark_json::Text::try_new(request.user)
                .map_err(|error| Error::from(store::Failure::utf8(error)))?;
            if user.is_empty() {
                return Err(Error::from(store::Failure::EmptyUser));
            }
            let value = sark_json::Text::try_new(request.value)
                .map_err(|error| Error::from(store::Failure::utf8(error)))?;
            let score = match value.as_str().parse::<f64>() {
                Ok(number) if number.is_finite() => number,
                Ok(number) => return Err(Error::from(store::Failure::Nonfinite {
                    value: value.into_inner(), number,
                })),
                Err(error) => return Err(Error::from(store::Failure::Number {
                    value: value.into_inner(), error,
                })),
            };
            let added = redis.float::<u64, false>(b"ZADD", BOARD_KEY, score, user.as_slice())
                .await.map_err(|error| Error::from(store::Failure::Reply(error)))?;
            let total = redis.command(&[b"ZCARD", BOARD_KEY]).await
                .map_err(|error| Error::new(store::Failure::Reply(error), Some(added)))?;
            Ok(Reply::ok(Added { ok: true, added, total }))
        },
        GET "/top" => request(query) async(capacity = MAX_CONNECTIONS, body = discarded)
        async |request: Top<'_>, redis| {
            let value = sark_json::Text::try_new(request.n)
                .map_err(|error| Error::from(store::Failure::utf8(error)))?;
            let count = value.as_str().parse::<i64>().map_err(|error| {
                Error::from(store::Failure::Count { value: value.into_inner(), error })
            })?;
            let stop = count.saturating_sub(1).clamp(0, i64::from(store::FRAME_VALUES));
            let rows = redis.range(b"ZREVRANGE", &[b"WITHSCORES"], BOARD_KEY, 0, stop)
                .await.map_err(|error| Error::from(store::Failure::Reply(error)))?;
            Groups::try_text(rows)
                .map(|rows| Reply::ok(Scores(rows)))
                .map_err(|error| Error::from(store::Failure::Member(error)))
        },
        GET "/rank/:user" => request(path) async(capacity = MAX_CONNECTIONS, body = discarded)
        async |request: Rank<'_>, redis| {
            let user = sark_json::Text::try_new(request.user)
                .map_err(|error| Error::from(store::Failure::utf8(error)))?;
            if user.is_empty() {
                return Err(Error::from(store::Failure::EmptyUser));
            }
            let rank = redis.command(&[b"ZREVRANK", BOARD_KEY, user.as_slice()])
                .await.map_err(|error| Error::from(store::Failure::Reply(error)))?;
            let rank = Option::ok_or(rank, store::Failure::Missing).map_err(Error::from)?;
            let score = redis.command(&[b"ZSCORE", BOARD_KEY, user.as_slice()])
                .await.map_err(|error| Error::from(store::Failure::Reply(error)))?;
            Ok(Reply::ok(Position { user, rank, score }))
        },
    }
}

fn main() -> ExitCode {
    match store::start("leaderboard") {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => error.report(),
    }
}
