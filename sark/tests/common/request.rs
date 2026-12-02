use o3::buffer::storage;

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
