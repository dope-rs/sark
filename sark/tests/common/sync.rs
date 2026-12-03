use sark_http::payload::{fixed, response::status::Code};

#[sark::response(raw)]
pub struct Fixed<'d> {
    pub status: Code,
    pub body: fixed::Body<'d>,
}

#[sark::handler]
fn static_only() -> Fixed<'d> {
    Fixed {
        status: Code::OK,
        body: fixed::Body::new(b"static-only"),
    }
}

sark::define_task_route! {
    pub StaticRouter: sark::EmptyState => {
        GET "/static" => static_only,
    }
}
