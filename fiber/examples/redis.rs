use std::process::{ExitCode, Termination};

use cartel_redis::client::ops::{Counters as _, Keys as _};
use cartel_redis::{Bytes, value::reply};
use o3::buffer::write::{Init, Sink, consume};
use sark_core::{
    http::payload::response::{Encode, exact, status::Code},
    json::writing::{Size, Write as _},
};

mod error;
pub mod input;
mod provider;
pub mod store;

const MAX_CONNECTIONS: usize = 1024;
const HTTP_LISTENER_ID: u8 = 0;
const DATE_UPDATER_ID: u8 = 1;
const REDIS_CONNECTOR_ID: u8 = 2;
const VISIT_KEY: &[u8] = b"sark:visits";
#[sark::response(exact)]
#[header("content-type", "text/plain; charset=utf-8")]
#[header("x-redis-key", "sark:visits")]
struct Response<B: exact::Body> {
    status: Code,
    body: B,
}

struct Visits(i64);

impl exact::Body for Visits {
    fn encoded_len(&self) -> usize {
        b"Visits: \n".len() + self.0.json_size()
    }
}

impl Encode for Visits {
    fn encode<W: Init<Error = consume::Error>>(self, out: &mut W) -> Result<(), consume::Error> {
        out.write_slice(b"Visits: ")?;
        out.put_i64(self.0)?;
        out.write_slice(b"\n")
    }
}

struct Line<T>(T);

impl<T: AsRef<[u8]>> exact::Body for Line<T> {
    fn encoded_len(&self) -> usize {
        self.0.as_ref().len() + 1
    }
}

impl<T: AsRef<[u8]>> Encode for Line<T> {
    fn encode<W: Sink<Error = consume::Error>>(self, out: &mut W) -> Result<(), consume::Error> {
        out.write_slices([self.0.as_ref(), b"\n"])
    }
}

struct Failure<'app, 'd>(
    reply::Failure<cartel_redis::Error<'d, REDIS_CONNECTOR_ID>, Bytes<'app, 'd>>,
);

impl AsRef<[u8]> for Failure<'_, '_> {
    fn as_ref(&self) -> &[u8] {
        store::reply_message(&self.0)
    }
}

type Error<'app, 'd> = Response<Line<Failure<'app, 'd>>>;

impl<'app, 'd> From<reply::Failure<cartel_redis::Error<'d, REDIS_CONNECTOR_ID>, Bytes<'app, 'd>>>
    for Error<'app, 'd>
{
    fn from(
        error: reply::Failure<cartel_redis::Error<'d, REDIS_CONNECTOR_ID>, Bytes<'app, 'd>>,
    ) -> Self {
        Self {
            status: Code::BAD_GATEWAY,
            body: Line(Failure(error)),
        }
    }
}

sark::define_route! {
    App: cartel_redis::client::Node<REDIS_CONNECTOR_ID> => {
        GET "/" => async(capacity = MAX_CONNECTIONS, body = discarded)
        async |_: (), redis| {
            redis.incr(VISIT_KEY).await
                .map(|visits| Response { status: Code::OK, body: Visits(visits) })
                .map_err(Error::from)
        },
        GET "/reset" => async(capacity = MAX_CONNECTIONS, body = discarded)
        async |_: (), redis| {
            redis.del(&[VISIT_KEY]).await
                .map(|_| Response { status: Code::OK, body: Line(b"reset".as_slice()) })
                .map_err(Error::from)
        },
    }
}

fn main() -> ExitCode {
    match store::start("redis") {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => error.report(),
    }
}
