use sark_core::http::payload::response::status;

use crate::common::support::Fixed;

#[sark_fiber::request(full)]
pub struct FullReq {}

#[sark_fiber::request]
pub struct RoutedReq {
    #[path]
    id: storage::Shared,
    #[query("tag", default = "")]
    tag: storage::Shared,
}

#[sark_fiber::handler]
pub(crate) fn minimal() -> Fixed<'d> {
    Fixed::ok(b"minimal")
}

#[sark_fiber::handler(request = FullReq)]
pub(crate) fn full() -> Fixed<'d> {
    Fixed::ok(b"full")
}

#[sark_fiber::handler]
pub(crate) fn routed(req: RoutedReq) -> Fixed<'d> {
    Fixed::new(
        if req.id == b"42" && req.tag == b"rust" {
            status::Code::IM_A_TEAPOT
        } else {
            status::Code::OK
        },
        b"routed",
    )
}

sark_fiber::define_route! {
    pub(crate) SelectiveDispatch: () => {
        GET "/minimal" | "/items/new" | "/items/42suffix" => minimal,
        GET "/full" | "/items/42suffix.gz" => full,
        GET "/items/:id" | "/public/items/:id" => request(path, query) routed,
        GET "/number/:req" => request(path) crate::common::h1::show,
    }
}
