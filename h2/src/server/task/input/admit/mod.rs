use crate::{frame::numbers, server::{RequestHead, payload}, stream};
use sark_core::{
    body::{admit, flow},
    life::{self, exchange},
    manifold::stream::Boundary,
    request::Projection,
    route,
};

use sark_http::{payload::response::status::Code, request::Id};
use std::convert::Infallible;

pub(in crate::server) mod raw;

pub(in crate::server::task) fn head<'d, C, O, const TASK: bool>(
    call: exchange::Id<O, stream::Key>,
    mode: &mut impl life::Mode<O, stream::Key>,
    length: Option<usize>,
    max_body: usize,
    limit: usize,
    boundary: Boundary,
) -> Result<admit::Start, numbers::ErrorCode>
where
    C: flow::raw::Buffer<'d>,
    O: Copy,
{
    let plan = admit::Plan::new(C::INTAKE.retention(), max_body, admit::Length::from_option(length));
    let start = plan.try_start(limit, boundary);
    if TASK {
        if start.is_ok() {
            mode.observe(life::Event::HeadAdmitted(call));
        }
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
    }
    start.map_err(|error| payload::Error::Body(error).code())
}

pub(in crate::server::task) fn fields<'d, Q>(head: RequestHead<Q>, id: Id<'d>) -> Result<Q::Fields, Code>
where
    Q: route::Own<'d, Infallible, Infallible>,
{
    Q::fields(Q::Head::retain(head), id).map_err(|error| Q::reject(error).status())
}
