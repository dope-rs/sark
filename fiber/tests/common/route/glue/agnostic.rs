use sark_http::{
    field::{Entry, Lower, Pseudo, Value, head},
    literal,
    payload::{fixed, response::status},
};

#[sark_fiber::response(raw)]
#[header("content-type", "text/plain")]
pub struct Reply<'d> {
    pub status: status::Code,
    pub body: fixed::Body<'d>,
}

#[sark_fiber::handler]
pub(crate) fn plain_h() -> Reply<'d> {
    Reply {
        status: status::Code::OK,
        body: fixed::Body::new(b"ok"),
    }
}

/// Declares path fields opposite to positional route order to check binding by name.
#[sark_fiber::request]
pub struct PairReq {
    #[path]
    pub __sark_m: storage::Shared,
    #[path]
    pub req: storage::Shared,
    #[header("accept-encoding")]
    pub encoding: Option<head::Qualities>,
}

#[sark_fiber::handler]
pub(crate) fn pair_h(req: PairReq) -> Reply<'d> {
    Reply {
        status: if req.__sark_m == b"alpha" && req.req == b"beta" {
            status::Code::IM_A_TEAPOT
        } else {
            status::Code::BAD_REQUEST
        },
        body: fixed::Body::new(b"named-pair"),
    }
}

sark_fiber::define_route! {
    pub(crate) AgnApp: sark_fiber::EmptyState => {
        GET "/json" => plain_h,
        GET "/users/:req/teams/:__sark_m" => request(path, header) pair_h,
        OPTIONS "*" => plain_h,
    }
}

pub const FIELDS: [Entry<'static>; 3] = [
    Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"GET"))),
    HTTPS,
    Entry::pseudo(
        Pseudo::Path,
        literal!(Value::try_bytes(b"/users/beta/teams/alpha")),
    ),
];

const HTTPS: Entry<'_> = Entry::pseudo(Pseudo::Scheme, literal!(Value::try_bytes(b"https")));
const ENCODING: Lower<&[u8]> = literal!(Lower::try_bytes(b"accept-encoding"));

pub const BAD_ENCODING: [Entry<'static>; 2] = [
    Entry::new(ENCODING, literal!(Value::try_bytes(b"gzip"))),
    Entry::new(ENCODING, literal!(Value::try_bytes(b"gzip;q=2"))),
];

pub const ASTERISK: [Entry<'static>; 4] = [
    Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"OPTIONS"))),
    HTTPS,
    Entry::pseudo(
        Pseudo::Authority,
        literal!(Value::try_bytes(b"example.test")),
    ),
    Entry::pseudo(Pseudo::Path, literal!(Value::try_bytes(b"*"))),
];
