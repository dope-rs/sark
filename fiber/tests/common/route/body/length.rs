use crate::common::route::body::OwnedReply;
use sark_http::payload::response::status;

#[sark_fiber::handler]
pub(crate) fn echo() -> OwnedReply {
    OwnedReply {
        status: status::Code::OK,
        body: b"echoed".to_vec(),
    }
}

sark_fiber::define_route! {
    pub(crate) ClOverflowDispatch: () => {
        GET "/ping" => crate::common::route::body::ping,
        POST "/echo" => echo,
    }
}
