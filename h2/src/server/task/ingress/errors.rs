use o3::depot::map::direct;
use sark_core::route;

use crate::{conn, frame::numbers, server::payload, stream};

pub fn reject(
    slot: direct::Error<stream::Key>,
    released: Result<(), payload::Error>,
) -> conn::Error {
    match released {
        Ok(()) => conn::Error::Incoming(slot),
        Err(payload::Error::Body(error)) => conn::Error::IncomingBody { slot, error },
        Err(payload::Error::Segments(error)) => conn::Error::IncomingSegments { slot, error },
    }
}

pub fn reject_code(error: route::Reject) -> numbers::ErrorCode {
    match error {
        route::Reject::BadRequest => numbers::ErrorCode::ProtocolError,
        route::Reject::Internal => numbers::ErrorCode::InternalError,
        route::Reject::Unavailable => numbers::ErrorCode::RefusedStream,
        route::Reject::PayloadTooLarge => numbers::ErrorCode::EnhanceYourCalm,
    }
}
