use o3::buffer::segments;
use sark_core::body;

use crate::frame::numbers;

#[derive(Debug)]
pub enum Error {
    Body(body::Error),
    Segments(segments::raw::JoinError),
}

impl Error {
    pub const fn code(&self) -> numbers::ErrorCode {
        match self {
            Self::Body(cause) => numbers::ErrorCode::CODES.body(cause),
            Self::Segments(segments::raw::JoinError::Foreign) => numbers::ErrorCode::InternalError,
            Self::Segments(segments::raw::JoinError::Segments(cause)) => {
                numbers::ErrorCode::CODES.segments(cause)
            }
        }
    }
}
