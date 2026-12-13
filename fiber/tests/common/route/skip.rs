use sark_core::http::payload::response::status;

use crate::common::{
    route::baseline::{self, Full},
    support::Text,
};

const OK: Text<'static> = Text::new(status::Code::OK, &baseline::OK);

#[sark_fiber::static_response(status::Code::OK, &baseline::OK)]
#[header("content-type", "text/plain")]
#[skip(date)]
pub struct Lean;

#[sark_fiber::handler]
#[skip(date)]
pub(crate) async fn no_date() -> Text<'d> {
    OK
}

sark_fiber::define_route! {
    pub SkipDispatch: () => {
        GET "/lean" => Lean,
        GET "/full" => Full,
        GET "/no-date" => async(capacity = 1, body = discarded) no_date,
    }
}
