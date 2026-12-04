use o3::buffer::storage;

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

#[sark::request(ordered)]
pub struct Ordered {
    #[query("count", default = "0")]
    pub count: usize,
    #[query("limit", default = "0")]
    pub limit: u64,
}

#[sark_json::json(ordered)]
pub struct Payload {
    pub value: u64,
}

#[sark::request]
#[json_body(Payload)]
pub struct Json {}

#[sark_json::json(ordered, plain)]
pub struct PlainBody {
    pub text: storage::Shared,
    #[field(raw)]
    pub number: storage::Shared,
}

#[sark::request(ordered)]
#[json_body(PlainBody)]
pub struct Plain {}
