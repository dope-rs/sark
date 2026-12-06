use crate::server::RequestHead;
use sark_core::{request::Projection, route};
use sark_http::{payload::response::status::Code, request::Id};
use std::convert::Infallible;

pub(in crate::server) mod raw;

pub(in crate::server::task) fn fields<'d, Q>(
    head: RequestHead<Q>,
    id: Id<'d>,
) -> Result<Q::Fields, Code>
where
    Q: route::Own<'d, Infallible, Infallible>,
{
    Q::fields(Q::Head::retain(head), id).map_err(|error| Q::reject(error).status())
}
