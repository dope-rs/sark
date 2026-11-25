use std::process::{ExitCode, Termination};

use cartel_redis::{
    api::{Client, Storage},
    value::source::Scored as _,
};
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

type Failure<'region, C> =
    store::Failure<<C as Storage>::Error, <C as Storage>::Scored, Bytes<'region>>;

#[sark_json::json(try_encode)]
struct Problem<'region, C: Storage> {
    #[field(nested)]
    error: Failure<'region, C>,
    added: Option<u64>,
}

type Error<'region, C> = Reply<Problem<'region, C>>;

impl<'region, C: Storage> Error<'region, C> {
    fn new(error: Failure<'region, C>, added: Option<u64>) -> Self {
        Self {
            status: error.status(),
            body: Line(Problem { error, added }),
        }
    }
}

impl<'region, C: Storage> From<Failure<'region, C>> for Error<'region, C> {
    fn from(error: Failure<'region, C>) -> Self {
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

#[sark::handler]
async fn post_score<C>(request: Submit, redis: &C) -> Result<Reply<Added>, Error<'_, C>>
where
    C: Client<'_, REDIS_CONNECTOR_ID>,
{
    let user = sark_json::Text::try_new(request.user).map_err(store::Failure::utf8)?;
    if user.is_empty() {
        return Err(store::Failure::EmptyUser.into());
    }
    let value = sark_json::Text::try_new(request.value).map_err(store::Failure::utf8)?;
    let score = match value.as_str().parse::<f64>() {
        Ok(number) if number.is_finite() => number,
        Ok(number) => {
            return Err(store::Failure::Nonfinite {
                value: value.into_inner(),
                number,
            }
            .into());
        }
        Err(error) => {
            return Err(store::Failure::Number {
                value: value.into_inner(),
                error,
            }
            .into());
        }
    };
    let added = redis
        .sorted_sets()
        .add(BOARD_KEY, score, user.as_slice())
        .await
        .map_err(store::Failure::Reply)?;
    let total = redis
        .sorted_sets()
        .len(BOARD_KEY)
        .await
        .map_err(|error| Error::new(store::Failure::Reply(error), Some(added)))?;
    Ok(Reply::ok(Added {
        ok: true,
        added,
        total,
    }))
}

#[sark::handler]
async fn get_top<C>(request: Top, redis: &C) -> Result<Reply<Scores<C::Text>>, Error<'_, C>>
where
    C: Client<'_, REDIS_CONNECTOR_ID>,
{
    let value = sark_json::Text::try_new(request.n).map_err(store::Failure::utf8)?;
    let count = value
        .as_str()
        .parse::<i64>()
        .map_err(|error| store::Failure::Count {
            value: value.into_inner(),
            error,
        })?;
    let stop = count
        .saturating_sub(1)
        .clamp(0, i64::from(store::FRAME_VALUES));
    let rows = redis
        .sorted_sets()
        .rev_range(BOARD_KEY, 0, stop)
        .await
        .map_err(store::Failure::Reply)?;
    Ok(Reply::ok(Scores(
        rows.try_text().map_err(store::Failure::Member)?,
    )))
}

#[sark::handler]
async fn get_rank<C>(request: Rank, redis: &C) -> Result<Reply<Position<'_>>, Error<'_, C>>
where
    C: Client<'_, REDIS_CONNECTOR_ID>,
{
    let user = sark_json::Text::try_new(request.user).map_err(store::Failure::utf8)?;
    if user.is_empty() {
        return Err(store::Failure::EmptyUser.into());
    }
    let sets = redis.sorted_sets();
    let rank = sets
        .reverse_rank(BOARD_KEY, user.as_slice())
        .await
        .map_err(store::Failure::Reply)?
        .ok_or(store::Failure::Missing)?;
    let score = redis
        .sorted_sets()
        .score(BOARD_KEY, user.as_slice())
        .await
        .map_err(store::Failure::Reply)?;
    Ok(Reply::ok(Position { user, rank, score }))
}

sark::define_route! {
    App<C>: C where C: Client<'_, REDIS_CONNECTOR_ID> => {
        POST "/score" => request(query) async(capacity = MAX_CONNECTIONS, body = discarded) post_score,
        GET "/top" => request(query) async(capacity = MAX_CONNECTIONS, body = discarded) get_top,
        GET "/rank/:user" => request(path) async(capacity = MAX_CONNECTIONS, body = discarded) get_rank,
    }
}

fn main() -> ExitCode {
    let mut signal = std::mem::MaybeUninit::uninit();
    match store::start(o3::mem::slot::Vacant::new(&mut signal), "leaderboard") {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => error.report(),
    }
}
