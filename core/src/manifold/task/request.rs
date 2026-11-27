use o3::buffer::storage;
use sark_http::request::Id;
use crate::{body, request, route};

pub enum Input<'d, R: route::Own> {
    Buffered {
        head: <R::Head as request::raw::Projection<R>>::Data<storage::Shared>,
        id: Id<'d>,
        body: body::Body<'d, R::Codec<'d>>,
    },
    Ready { request: R::Ready<'d> },
}
