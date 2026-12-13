use std::net::{Ipv4Addr, SocketAddr};

use clap::{Command, arg};

use sark::core::http::{
    field::text::IntError,
    payload::{fixed, response::status::Code},
};
use sark_fiber::run::{Error, Listen as _};

#[sark::request]
struct Sum {
    #[query("a", default = "0")]
    a: u64,
    #[query("b", default = "0")]
    b: u64,
}

#[sark::request]
struct SumBody {
    #[query("a", default = "0")]
    a: u64,
    #[query("b", default = "0")]
    b: u64,
    #[ascii_u64_body]
    payload: Result<u64, IntError>,
}

#[sark::response(json)]
#[status(Code::OK)]
#[header("content-type", "text/plain")]
struct Number {
    body: u64,
}

#[sark::response(raw)]
#[header("content-type", "text/plain")]
struct Plain<'d> {
    status: Code,
    body: fixed::Body<'d>,
}

#[sark::static_response(Code::OK, b"ok")]
#[header("content-type", "text/plain")]
struct Pipeline;

fn total<'d>(values: [u64; 3]) -> Result<Number, Plain<'d>> {
    values
        .into_iter()
        .try_fold(0_u64, u64::checked_add)
        .map(|body| Number { body })
        .ok_or(Plain {
            status: Code::BAD_REQUEST,
            body: fixed::Body::new(b"integer overflow"),
        })
}

#[sark::handler]
#[skip(gzip)]
fn sum(request: Sum) -> Result<Number, Plain<'d>> {
    total([request.a, request.b, 0])
}

#[sark::handler]
#[skip(gzip)]
fn sum_body(request: SumBody) -> Result<Number, Plain<'d>> {
    match request.payload {
        Ok(value) => total([request.a, request.b, value]),
        Err(_) => Err(Plain {
            status: Code::BAD_REQUEST,
            body: fixed::Body::new(b"invalid body"),
        }),
    }
}

sark::define_route! {
    Hello: () => {
        GET "/sum" => request(query) sum,
        POST "/sum" => request(query) sum_body,
        GET "/pipeline" => Pipeline,
    }
}

fn main() -> Result<(), Error> {
    let bind = Command::new("hello")
        .disable_help_flag(true)
        .arg(
            arg!([bind] ...)
                .allow_hyphen_values(true)
                .trailing_var_arg(true),
        )
        .get_matches()
        .get_one::<String>("bind")
        .and_then(|bind| bind.parse().ok())
        .unwrap_or(SocketAddr::from((Ipv4Addr::LOCALHOST, 8080)));
    Hello::listen::<1024>(bind)
}
