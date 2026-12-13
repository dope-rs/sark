use o3::depot::{arena::linked, queue::pool};
use sark_core::manifold::stream::Boundary;

use crate::client::state::calls::{Pending, Response};

pub(in crate::client) struct Record<'d> {
    pub(in crate::client) response: Option<Response<'d>>,
    pub(super) boundary: Boundary,
}

pub(super) fn vacant<'a>(
    lane: &'a mut pool::Lane<'_, Pending>,
) -> Result<linked::raw::Vacant<Pending, linked::raw::Bound<'a, Pending>>, crate::Status> {
    let Some(permit) = lane.vacant() else {
        return Err(crate::Status::new(
            crate::Code::ResourceExhausted,
            crate::Reason::PendingRequests,
        ));
    };
    Ok(permit)
}
