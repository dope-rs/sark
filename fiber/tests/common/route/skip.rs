use sark_http::payload::{fixed, response::status};

#[sark_fiber::response(raw)]
#[header("content-type", "text/plain")]
pub struct PingReply<'d> {
    status: status::Code,
    body: fixed::Body<'d>,
}

static OK_BODY: [u8; 2] = *b"ok";

const OK: PingReply<'static> = PingReply {
    status: status::Code::OK,
    body: fixed::Body::new(&OK_BODY),
};

#[sark_fiber::static_response(status::Code::OK, &OK_BODY)]
#[header("content-type", "text/plain")]
#[skip(date, server)]
pub struct Lean;

#[sark_fiber::static_response(status::Code::OK, &OK_BODY)]
#[header("content-type", "text/plain")]
pub struct Full;

#[sark_fiber::handler]
#[skip(server)]
pub fn no_server() -> PingReply<'d> {
    OK
}

#[sark_fiber::handler]
#[skip(date)]
pub async fn no_date() -> PingReply<'d> {
    OK
}

sark_fiber::define_route! {
    pub SkipDispatch: () => {
        GET "/lean" => Lean,
        GET "/full" => Full,
        GET "/no-server" => no_server,
        GET "/no-date" => async(capacity = 1, body = discarded) no_date,
    }
}
