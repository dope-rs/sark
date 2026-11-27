use std::process::{ExitCode, Termination};

use cartel_redis::client::{Redis, ReplyError};
use o3::buffer::write::{Sink, consume};
use sark_http::payload::response::{Encode, exact, status::Code};
use sark_json::writing::{Size, Write as _};

mod error;
pub mod input;
pub mod store;
mod worker;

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
    fn encode<W: Sink<Error = consume::Error>>(self, out: &mut W) -> Result<(), consume::Error> {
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

struct Failure<'app, 'd>(ReplyError<'app, 'd, REDIS_CONNECTOR_ID>);

impl AsRef<[u8]> for Failure<'_, '_> {
    fn as_ref(&self) -> &[u8] {
        store::reply_message(self.0.kind())
    }
}

type Error<'app, 'd> = Response<Line<Failure<'app, 'd>>>;

impl<'app, 'd> From<ReplyError<'app, 'd, REDIS_CONNECTOR_ID>> for Error<'app, 'd> {
    fn from(error: ReplyError<'app, 'd, REDIS_CONNECTOR_ID>) -> Self {
        Self {
            status: Code::BAD_GATEWAY,
            body: Line(Failure(error)),
        }
    }
}

#[sark::handler]
async fn visit<'app, 's: 'app, 'd: 's, B: ?Sized>(
    redis: &Redis<'app, 's, 'd, B, REDIS_CONNECTOR_ID>,
) -> Result<Response<Visits>, Error<'app, 'd>> {
    let visits = redis.command::<i64, _>(&[b"INCR", VISIT_KEY]).await?;
    Ok(Response {
        status: Code::OK,
        body: Visits(visits),
    })
}

#[sark::handler]
async fn reset<'app, 's: 'app, 'd: 's, B: ?Sized>(
    redis: &Redis<'app, 's, 'd, B, REDIS_CONNECTOR_ID>,
) -> Result<Response<Line<&'static [u8]>>, Error<'app, 'd>> {
    redis.command::<u64, _>(&[b"DEL", VISIT_KEY]).await?;
    Ok(Response {
        status: Code::OK,
        body: Line(b"reset".as_slice()),
    })
}

sark::define_route! {
    App<'app, 's: 'app, 'd: 's, B: ?Sized>: Redis<'app, 's, 'd, B, REDIS_CONNECTOR_ID> => {
        GET "/" => async(capacity = MAX_CONNECTIONS, body = discarded) visit,
        GET "/reset" => async(capacity = MAX_CONNECTIONS, body = discarded) reset,
    }
}

fn main() -> ExitCode {
    let mut signal = std::mem::MaybeUninit::uninit();
    match store::start(o3::mem::slot::Vacant::new(&mut signal), "redis") {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => error.report(),
    }
}
