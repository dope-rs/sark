use crate::common::Yield;
use sark::http::payload::{fixed, response::status::Code};

#[sark::response(raw)]
pub(crate) struct Reply<'d> {
    status: Code,
    body: fixed::Body<'d>,
}

#[sark::handler]
pub(crate) async fn ready() -> Reply<'d> {
    Yield::new().await;
    Reply {
        status: Code::OK,
        body: fixed::Body::new(b"ok"),
    }
}

sark::define_route! {
    #[dual]
    pub(crate) App: () => {
        GET "/" => async(capacity = 1, body = discarded) ready,
    }
}

sark::define_route! {
    #[dual]
    pub(crate) Headers: () => {
        HEAD "/" => async(capacity = 1, body = discarded) ready,
    }
}
