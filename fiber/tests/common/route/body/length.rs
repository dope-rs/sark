use crate::common::support::Reply;

#[sark_fiber::handler]
pub(crate) fn echo() -> Reply {
    Reply::ok(b"echoed".to_vec())
}

sark_fiber::define_route! {
    pub(crate) ClOverflowDispatch: () => {
        GET "/ping" => crate::common::route::body::ping,
        POST "/echo" => echo,
    }
}
