use crate::common::support::Reply;

#[sark_fiber::handler]
#[gzip(required)]
pub(crate) fn gzip() -> Reply {
    Reply::ok(b"hello".to_vec())
}

sark_fiber::define_route! {
    pub(crate) HelloDispatch: () => {
        GET "/hello" => gzip,
    }
}
