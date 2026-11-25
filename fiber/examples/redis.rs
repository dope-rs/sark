use std::process::{ExitCode, Termination};

use cartel_redis::{api::Client, client::nonempty, value::source};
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

struct Failure<E>(E);

impl<E: source::Error> AsRef<[u8]> for Failure<E> {
    fn as_ref(&self) -> &[u8] {
        store::reply_message(&self.0)
    }
}

type Error<E> = Response<Line<Failure<E>>>;

impl<E: source::Error> From<E> for Error<E> {
    fn from(error: E) -> Self {
        Self {
            status: Code::BAD_GATEWAY,
            body: Line(Failure(error)),
        }
    }
}

#[sark::handler]
async fn visit<C>(redis: &C) -> Result<Response<Visits>, Error<C::Error>>
where
    C: Client<'_, REDIS_CONNECTOR_ID>,
{
    let visits = redis.basic().incr(VISIT_KEY).await?;
    Ok(Response {
        status: Code::OK,
        body: Visits(visits),
    })
}

#[sark::handler]
async fn reset<C>(redis: &C) -> Result<Response<Line<&'static [u8]>>, Error<C::Error>>
where
    C: Client<'_, REDIS_CONNECTOR_ID>,
{
    redis
        .basic()
        .del(nonempty::Slice::from_ref(&VISIT_KEY))
        .await?;
    Ok(Response {
        status: Code::OK,
        body: Line(b"reset".as_slice()),
    })
}

sark::define_route! {
    App<C>: C where C: Client<'_, REDIS_CONNECTOR_ID> => {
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
