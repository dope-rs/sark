use sark_http::{
    field::text::IntError,
    payload::{
        fixed,
        response::{self, status},
    },
};

#[sark_fiber::request]
pub struct Request {
    #[query("a", default = "0")]
    a: u64,
    #[query("b", default = "0")]
    b: u64,
    #[ascii_u64_body]
    value: Result<u64, IntError>,
}

#[sark_fiber::response(json)]
pub struct Reply {
    status: status::Code,
    body: u64,
}

#[sark_fiber::handler]
pub(crate) fn sum(request: Request) -> Result<Reply, response::Static<'d, ()>> {
    let body = match request.value {
        Ok(value) => request
            .a
            .checked_add(request.b)
            .and_then(|sum| sum.checked_add(value))
            .ok_or(fixed::Body::new(b"sum")),
        Err(error) => Err(fixed::Body::new(match error {
            IntError::Empty => b"empty",
            IntError::InvalidByte => b"invalid",
            IntError::Overflow => b"overflow",
        })),
    }
    .map_err(|body| response::Static::new(status::Code::BAD_REQUEST, (), body))?;
    Ok(Reply {
        status: status::Code::OK,
        body,
    })
}
