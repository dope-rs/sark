use std::process::{ExitCode, Termination};

use cartel_redis::client::ops::Sorted as _;
use cartel_redis::protocol::parser::frame::Groups;
use o3::buffer::write::Init;
use sark::core::request::Bytes;
use sark_core::{
    http::payload::response::{exact::Overflow, status::Code},
    json::{
        Text,
        writing::{TryEncode, TrySize},
    },
};
use scores::Scores;

const BOARD_KEY: &[u8] = b"sark:leaderboard";
const MAX_CONNECTIONS: usize = 1024;
const HTTP_LISTENER_ID: u8 = 0;
const DATE_UPDATER_ID: u8 = 1;
const REDIS_CONNECTOR_ID: u8 = 2;

mod error;
pub mod input;
mod provider;
mod scores;
pub mod store;

#[sark_core::json(try_encode)]
struct Added {
    ok: bool,
    added: u64,
    total: u64,
}

#[sark_core::json(try_encode)]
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
    fn try_write<W: Init>(&self, writer: &mut W) -> Result<(), W::Error> {
        self.0.try_write(writer)?;
        writer.write_slice(b"\n")
    }
}

#[sark::response(json)]
#[header("content-type", "application/json")]
#[header("x-board-key", "sark:leaderboard")]
struct Reply<T: TryEncode + TrySize> {
    status: Code,
    body: Line<T>,
}

impl<T: TryEncode + TrySize> Reply<T> {
    fn ok(body: T) -> Self {
        Self {
            status: Code::OK,
            body: Line(body),
        }
    }
}

type Failure<'region, 's, 'app, 'd> = store::Failure<'s, 'app, 'd, Bytes<'region>>;

#[sark_core::json(try_encode)]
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
    user: Shared,
    #[query("value", default = "")]
    value: Shared,
}

#[sark::request(ordered)]
struct Top {
    #[query("n", default = "10")]
    n: Shared,
}

#[sark::request]
struct Rank {
    #[path]
    user: Shared,
}

sark::define_route! {
    App: cartel_redis::client::Node<REDIS_CONNECTOR_ID> => {
        POST "/score" => request(query) async(capacity = MAX_CONNECTIONS, body = discarded)
        async |request: Submit<'_>, redis| {
            let user = Text::try_new(request.user)
                .map_err(|error| Error::from(store::Failure::utf8(error)))?;
            if user.is_empty() {
                return Err(Error::from(store::Failure::EmptyUser));
            }
            let value = request.value;
            let score = match str::from_utf8(value.as_slice()).map(str::parse::<f64>) {
                Ok(Ok(number)) if number.is_finite() => number,
                Ok(Ok(number)) => return Err(Error::from(store::Failure::Nonfinite { value, number })),
                Ok(Err(error)) => return Err(Error::from(store::Failure::Number { value, error })),
                Err(error) => return Err(Error::from(store::Failure::Utf8 { value, error })),
            };
            let added = redis.zadd(BOARD_KEY, score, user.as_slice())
                .await.map_err(store::Failure::Reply)?;
            let total = redis.zcard(BOARD_KEY).await
                .map_err(|error| Error::new(store::Failure::Reply(error), Some(added)))?;
            Ok(Reply::ok(Added { ok: true, added, total }))
        },
        GET "/top" => request(query) async(capacity = MAX_CONNECTIONS, body = discarded)
        async |request: Top<'_>, redis| {
            let value = request.n;
            let count = match str::from_utf8(value.as_slice()).map(str::parse::<i64>) {
                Ok(Ok(number)) => number,
                Ok(Err(error)) => return Err(Error::from(store::Failure::Count { value, error })),
                Err(error) => return Err(Error::from(store::Failure::Utf8 { value, error })),
            };
            let stop = count.saturating_sub(1).clamp(0, i64::from(store::FRAME_VALUES));
            let rows = redis.zrev_range_with_scores(BOARD_KEY, 0, stop)
                .await.map_err(store::Failure::Reply)?;
            Groups::try_text(rows)
                .map(|rows| Reply::ok(Scores(rows)))
                .map_err(|error| Error::from(store::Failure::Member(error)))
        },
        GET "/rank/:user" => request(path) async(capacity = MAX_CONNECTIONS, body = discarded)
        async |request: Rank<'_>, redis| {
            let user = Text::try_new(request.user)
                .map_err(|error| Error::from(store::Failure::utf8(error)))?;
            if user.is_empty() {
                return Err(Error::from(store::Failure::EmptyUser));
            }
            let rank = redis.zrev_rank(BOARD_KEY, user.as_slice())
                .await.map_err(store::Failure::Reply)?.ok_or(store::Failure::Missing)?;
            let score = redis.zscore(BOARD_KEY, user.as_slice())
                .await.map_err(store::Failure::Reply)?;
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
