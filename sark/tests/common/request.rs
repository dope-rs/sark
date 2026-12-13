use o3::buffer::storage;
use sark_core::{
    http::{h1::head::line, method::Known},
    request::query::{Entries, Uri},
};
use sark_core::{
    request::field::NumberError,
    route::{self, Schema, field::query::Fields as _},
};

pub const UNORDERED: &[u8] = b"/?&limit=7&counter=bad&flag=true&count=41&co=17&count=bad&&";
pub const ORDERED: &[u8] = b"/?count=41&limit=7";
pub const QUERY_PREFIX: &[u8] = b"countdown=41&limit=7";
pub const QUERY: &[u8] = b"count=41";
pub const BAD_QUERY: &[u8] = b"/path?count=41&flag=bad";

#[sark::request]
pub struct QueryReq {
    #[query("count", default = "0")]
    pub count: usize,
    #[query("limit", default = "0")]
    pub limit: u64,
    #[query("flag", default = "false")]
    pub flag: bool,
    #[query("co", default = "0")]
    pub prefix: u8,
}

#[derive(Default)]
pub struct Query {
    pub fields: QueryReqHeadersRaw,
    pub error: Option<route::Error<QueryReqIdentity>>,
    pub calls: usize,
}

impl line::Capture for Query {
    fn query<const LINE: bool>(
        &mut self,
        _: Known,
        _: &[u8],
        entries: &mut Entries<'_, false, Uri<LINE>>,
    ) {
        self.calls += 1;
        self.error = <QueryReq as Schema>::Query::parse(&mut self.fields, entries).err();
    }
}

#[sark::request]
pub struct Mixed {
    #[header("x-count", default = "7")]
    pub count: usize,
    #[query("min")]
    pub min: Option<Result<i32, NumberError>>,
}

#[sark::request(ordered)]
pub struct Ordered {
    #[query("count", default = "0")]
    pub count: usize,
    #[query("limit", default = "0")]
    pub limit: u64,
}

#[sark_core::json(ordered)]
pub struct Payload {
    pub value: u64,
}

#[sark::request]
#[json_body(Payload)]
pub struct Json {}

#[sark_core::json(ordered, plain)]
pub struct PlainBody {
    pub text: storage::Shared,
    #[field(raw)]
    pub number: storage::Shared,
}

#[sark::request(ordered)]
#[json_body(PlainBody)]
pub struct Plain {}
