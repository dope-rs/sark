use crate::{frame::numbers, server::payload, stream};
use sark_core::{
    body::{admit, flow},
    life::{self, exchange},
    manifold::stream::Boundary,
};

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
