use sark_http::payload::response::status;

use crate::common::route::body::OwnedReply;

#[sark_fiber::handler]
#[gzip(required)]
pub(crate) fn gzip() -> OwnedReply {
    OwnedReply {
        status: status::Code::OK,
        body: b"hello".to_vec(),
    }
}

sark_fiber::define_route! {
    pub(crate) HelloDispatch: () => {
        GET "/hello" => gzip,
    }
}
